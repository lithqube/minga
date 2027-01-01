//! redb-backed Raft log storage.
//!
//! Stores log entries, votes and the committed log id in a redb database.
//! Each log entry is serialized with [`crate::codec`] and stored under its log index.

use std::fmt::Debug;
use std::ops::RangeBounds;
use std::path::Path;
use std::sync::Arc;

use openraft::storage::{LogFlushed, RaftLogReader, RaftLogStorage};
use openraft::{
    AnyError, Entry, ErrorSubject, ErrorVerb, LogId, LogState, OptionalSend, StorageError,
    StorageIOError, Vote,
};
use redb::{Database, ReadableTable, ReadableTableMetadata, TableDefinition};
use std::sync::Mutex;

use crate::codec::{
    check_format, FORMAT_KEY, FORMAT_VERSION, V10_FORMAT_VERSION, V11_FORMAT_VERSION,
    V12_FORMAT_VERSION, V13_FORMAT_VERSION, V14_FORMAT_VERSION, V15_FORMAT_VERSION,
    V16_FORMAT_VERSION, V2_FORMAT_VERSION, V3_FORMAT_VERSION, V4_FORMAT_VERSION, V5_FORMAT_VERSION,
    V6_FORMAT_VERSION, V7_FORMAT_VERSION, V8_FORMAT_VERSION, V9_FORMAT_VERSION,
};
use crate::TypeConfig;

/// Log entries: log index → serialized entry.
const LOGS_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_logs");
/// Metadata: key → serialized value. Keys: `vote`, `committed`, `last_purged_log_id`,
/// `replay_floor` and `format_version` (a single byte, not JSON).
const META_TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");
/// The last log id the file held when a build with this key first opened it,
/// `null` for a new log. An older build wrote the entries up to it, under apply
/// rules a replay no longer follows, so they are purged at start (#242). Local
/// to this manager: never replicated.
const REPLAY_FLOOR_KEY: &str = "replay_floor";

/// Re-encodes each Raft entry and advances the marker atomically.
#[allow(clippy::result_large_err)]
fn migrate_logs(tx: &redb::WriteTransaction) -> Result<(), StorageIOError<u64>> {
    let entries = {
        let logs = tx.open_table(LOGS_TABLE).map_err(io_err)?;
        let mut entries = Vec::new();
        for row in logs.iter().map_err(io_err)? {
            let (index, value) = row.map_err(io_err)?;
            entries.push((index.value(), value.value().to_vec()));
        }
        entries
    };

    let mut logs = tx.open_table(LOGS_TABLE).map_err(io_err)?;
    for (index, value) in entries {
        let entry: Entry<TypeConfig> = crate::codec::decode(&value)
            .map_err(|e| io_err_any(ErrorSubject::LogIndex(index), ErrorVerb::Read, e))?;
        let encoded = crate::codec::encode(&entry)
            .map_err(|e| io_err_any(ErrorSubject::LogIndex(index), ErrorVerb::Write, e))?;
        logs.insert(index, encoded.as_slice()).map_err(io_err)?;
    }
    drop(logs);

    let mut meta = tx.open_table(META_TABLE).map_err(io_err)?;
    meta.insert(FORMAT_KEY, [FORMAT_VERSION].as_slice())
        .map_err(io_err)?;
    Ok(())
}

/// Reads [`REPLAY_FLOOR_KEY`], recording it first if the file has none.
#[allow(clippy::result_large_err)]
fn replay_floor(tx: &redb::WriteTransaction) -> Result<Option<LogId<u64>>, StorageIOError<u64>> {
    let read_err = |e| io_err_any(ErrorSubject::Logs, ErrorVerb::Read, e);
    let mut meta = tx.open_table(META_TABLE).map_err(io_err)?;
    if let Some(raw) = meta.get(REPLAY_FLOOR_KEY).map_err(io_err)? {
        return crate::codec::decode(raw.value()).map_err(read_err);
    }
    let logs = tx.open_table(LOGS_TABLE).map_err(io_err)?;
    let floor = match logs.last().map_err(io_err)? {
        Some((_, value)) => {
            let entry: Entry<TypeConfig> = crate::codec::decode(value.value()).map_err(read_err)?;
            Some(entry.log_id)
        }
        None => None,
    };
    let bytes = crate::codec::encode(&floor)
        .map_err(|e| io_err_any(ErrorSubject::Logs, ErrorVerb::Write, e))?;
    meta.insert(REPLAY_FLOOR_KEY, bytes.as_slice())
        .map_err(io_err)?;
    Ok(floor)
}

/// A redb-backed Raft log store.
pub struct RedbLogStore {
    db: Arc<Mutex<Database>>,
    replay_floor: Option<LogId<u64>>,
}

impl RedbLogStore {
    /// Opens or creates a log store at the given path.
    #[allow(clippy::result_large_err)]
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageIOError<u64>> {
        let db = Database::create(path).map_err(io_err)?;
        // Ensure tables exist, and that the file was written in the format this
        // build reads. On an error the transaction is dropped and nothing changes.
        let tx = db.begin_write().map_err(io_err)?;
        let (stored, empty) = {
            let logs = tx.open_table(LOGS_TABLE).map_err(io_err)?;
            let meta = tx.open_table(META_TABLE).map_err(io_err)?;
            let stored = meta
                .get(FORMAT_KEY)
                .map_err(io_err)?
                .map(|v| v.value().to_vec());
            let empty = logs.is_empty().map_err(io_err)? && meta.is_empty().map_err(io_err)?;
            (stored, empty)
        };

        if stored.as_deref() == Some(&[V2_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V3_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V4_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V5_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V6_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V7_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V8_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V9_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V10_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V11_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V12_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V13_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V14_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V15_FORMAT_VERSION])
            || stored.as_deref() == Some(&[V16_FORMAT_VERSION])
        {
            migrate_logs(&tx)?;
        } else {
            let mut meta = tx.open_table(META_TABLE).map_err(io_err)?;
            if check_format(stored.as_deref(), empty).map_err(io_err)? {
                meta.insert(FORMAT_KEY, [FORMAT_VERSION].as_slice())
                    .map_err(io_err)?;
            }
        }
        let replay_floor = replay_floor(&tx)?;
        tx.commit().map_err(io_err)?;
        Ok(Self {
            db: Arc::new(Mutex::new(db)),
            replay_floor,
        })
    }

    /// The last entry an older build may have written, if this file held any
    /// when it was first opened by a build that records it.
    pub fn replay_floor(&self) -> Option<LogId<u64>> {
        self.replay_floor
    }
}

impl Debug for RedbLogStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedbLogStore").finish()
    }
}

impl Clone for RedbLogStore {
    fn clone(&self) -> Self {
        Self {
            db: Arc::clone(&self.db),
            replay_floor: self.replay_floor,
        }
    }
}

impl RaftLogReader<TypeConfig> for RedbLogStore {
    async fn try_get_log_entries<RB: RangeBounds<u64> + Clone + Debug + OptionalSend>(
        &mut self,
        range: RB,
    ) -> Result<Vec<Entry<TypeConfig>>, StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_read().map_err(io_err)?;
        let table = tx.open_table(LOGS_TABLE).map_err(io_err)?;

        let start = match range.start_bound() {
            std::ops::Bound::Included(&s) => s,
            std::ops::Bound::Excluded(&s) => s + 1,
            std::ops::Bound::Unbounded => 0,
        };
        let end = match range.end_bound() {
            std::ops::Bound::Included(&e) => e + 1,
            std::ops::Bound::Excluded(&e) => e,
            std::ops::Bound::Unbounded => u64::MAX,
        };

        let mut entries = Vec::new();
        for result in table.range(start..end).map_err(io_err)? {
            let (_key, value) = result.map_err(io_err)?;
            let entry: Entry<TypeConfig> =
                crate::codec::decode(value.value()).map_err(|e| StorageError::IO {
                    source: StorageIOError::new(
                        ErrorSubject::Logs,
                        ErrorVerb::Read,
                        AnyError::new(&e),
                    ),
                })?;
            entries.push(entry);
        }
        Ok(entries)
    }
}

impl RaftLogStorage<TypeConfig> for RedbLogStore {
    type LogReader = Self;

    async fn get_log_state(&mut self) -> Result<LogState<TypeConfig>, StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_read().map_err(io_err)?;

        let mut last_purged_log_id: Option<LogId<u64>> = None;
        let mut last_log_id: Option<LogId<u64>> = None;

        // Check for purged log id in metadata.
        {
            let meta = tx.open_table(META_TABLE).map_err(io_err)?;
            if let Some(purged) = meta.get("last_purged_log_id").map_err(io_err)? {
                let log_id: LogId<u64> =
                    crate::codec::decode(purged.value()).map_err(|e| StorageError::IO {
                        source: StorageIOError::new(
                            ErrorSubject::Logs,
                            ErrorVerb::Read,
                            AnyError::new(&e),
                        ),
                    })?;
                last_purged_log_id = Some(log_id);
            }
        }

        // Find the last log entry.
        {
            let table = tx.open_table(LOGS_TABLE).map_err(io_err)?;
            if let Some(result) = table.range(0..u64::MAX).map_err(io_err)?.next_back() {
                let (_key, value) = result.map_err(io_err)?;
                let entry: Entry<TypeConfig> =
                    crate::codec::decode(value.value()).map_err(|e| StorageError::IO {
                        source: StorageIOError::new(
                            ErrorSubject::Logs,
                            ErrorVerb::Read,
                            AnyError::new(&e),
                        ),
                    })?;
                last_log_id = Some(entry.log_id);
            }
        }

        Ok(LogState {
            last_purged_log_id,
            last_log_id,
        })
    }

    async fn get_log_reader(&mut self) -> Self::LogReader {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &Vote<u64>) -> Result<(), StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_write().map_err(io_err)?;
        {
            let mut table = tx.open_table(META_TABLE).map_err(io_err)?;
            let bytes = crate::codec::encode(vote).map_err(|e| StorageError::IO {
                source: StorageIOError::new(
                    ErrorSubject::Vote,
                    ErrorVerb::Write,
                    AnyError::new(&e),
                ),
            })?;
            table.insert("vote", bytes.as_slice()).map_err(io_err)?;
        }
        tx.commit().map_err(io_err)?;
        Ok(())
    }

    async fn read_vote(&mut self) -> Result<Option<Vote<u64>>, StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_read().map_err(io_err)?;
        let table = tx.open_table(META_TABLE).map_err(io_err)?;
        match table.get("vote").map_err(io_err)? {
            Some(v) => {
                let vote: Vote<u64> =
                    crate::codec::decode(v.value()).map_err(|e| StorageError::IO {
                        source: StorageIOError::new(
                            ErrorSubject::Vote,
                            ErrorVerb::Read,
                            AnyError::new(&e),
                        ),
                    })?;
                Ok(Some(vote))
            }
            None => Ok(None),
        }
    }

    async fn save_committed(
        &mut self,
        committed: Option<LogId<u64>>,
    ) -> Result<(), StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_write().map_err(io_err)?;
        {
            let mut table = tx.open_table(META_TABLE).map_err(io_err)?;
            match committed {
                Some(log_id) => {
                    let bytes = crate::codec::encode(&log_id).map_err(|e| StorageError::IO {
                        source: StorageIOError::new(
                            ErrorSubject::Logs,
                            ErrorVerb::Write,
                            AnyError::new(&e),
                        ),
                    })?;
                    table
                        .insert("committed", bytes.as_slice())
                        .map_err(io_err)?;
                }
                None => {
                    table.remove("committed").map_err(io_err)?;
                }
            }
        }
        tx.commit().map_err(io_err)?;
        Ok(())
    }

    async fn read_committed(&mut self) -> Result<Option<LogId<u64>>, StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_read().map_err(io_err)?;
        let table = tx.open_table(META_TABLE).map_err(io_err)?;
        match table.get("committed").map_err(io_err)? {
            Some(v) => {
                let log_id: LogId<u64> =
                    crate::codec::decode(v.value()).map_err(|e| StorageError::IO {
                        source: StorageIOError::new(
                            ErrorSubject::Logs,
                            ErrorVerb::Read,
                            AnyError::new(&e),
                        ),
                    })?;
                Ok(Some(log_id))
            }
            None => Ok(None),
        }
    }

    async fn append<I>(
        &mut self,
        entries: I,
        callback: LogFlushed<TypeConfig>,
    ) -> Result<(), StorageError<u64>>
    where
        I: IntoIterator<Item = Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let db = self.db.lock().unwrap();
        let tx = db.begin_write().map_err(io_err)?;
        {
            let mut table = tx.open_table(LOGS_TABLE).map_err(io_err)?;
            for entry in entries {
                let index = entry.log_id.index;
                let bytes = crate::codec::encode(&entry).map_err(|e| StorageError::IO {
                    source: StorageIOError::new(
                        ErrorSubject::LogIndex(index),
                        ErrorVerb::Write,
                        AnyError::new(&e),
                    ),
                })?;
                table.insert(index, bytes.as_slice()).map_err(io_err)?;
            }
        }
        tx.commit().map_err(io_err)?;
        callback.log_io_completed(Ok(()));
        Ok(())
    }

    async fn truncate(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_write().map_err(io_err)?;
        {
            let mut table = tx.open_table(LOGS_TABLE).map_err(io_err)?;
            // Remove all entries with index >= log_id.index.
            let start = log_id.index;
            let to_remove: Vec<u64> = table
                .range(start..)
                .map_err(io_err)?
                .filter_map(|r| r.ok())
                .map(|(k, _)| k.value())
                .collect();
            for key in to_remove {
                table.remove(key).map_err(io_err)?;
            }
        }
        tx.commit().map_err(io_err)?;
        Ok(())
    }

    async fn purge(&mut self, log_id: LogId<u64>) -> Result<(), StorageError<u64>> {
        let db = self.db.lock().unwrap();
        let tx = db.begin_write().map_err(io_err)?;
        {
            let mut table = tx.open_table(LOGS_TABLE).map_err(io_err)?;
            // Remove all entries with index <= log_id.index.
            let end = log_id.index + 1;
            let to_remove: Vec<u64> = table
                .range(..end)
                .map_err(io_err)?
                .filter_map(|r| r.ok())
                .map(|(k, _)| k.value())
                .collect();
            for key in to_remove {
                table.remove(key).map_err(io_err)?;
            }
        }
        {
            // Record the purged log id.
            let mut meta = tx.open_table(META_TABLE).map_err(io_err)?;
            let bytes = crate::codec::encode(&log_id).map_err(|e| StorageError::IO {
                source: StorageIOError::new(
                    ErrorSubject::Logs,
                    ErrorVerb::Write,
                    AnyError::new(&e),
                ),
            })?;
            meta.insert("last_purged_log_id", bytes.as_slice())
                .map_err(io_err)?;
        }
        tx.commit().map_err(io_err)?;
        Ok(())
    }
}

fn io_err<E: std::error::Error + Send + Sync + 'static>(e: E) -> StorageIOError<u64> {
    StorageIOError::new(ErrorSubject::Store, ErrorVerb::Write, AnyError::new(&e))
}

fn io_err_any<E: std::error::Error + Send + Sync + 'static>(
    subject: ErrorSubject<u64>,
    verb: ErrorVerb,
    error: E,
) -> StorageIOError<u64> {
    StorageIOError::new(subject, verb, AnyError::new(&error))
}
