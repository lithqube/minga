//! Event bus abstraction for Minga.
//!
//! The bus is the channel for actual state: task status reports, node
//! heartbeats, lifecycle events, logs, and desired task assignments.
//! Desired state stays in Raft (`minga-state`); the bus carries actual state
//! and the manager-authored assignment projection.
//!
//! Two implementations:
//!
//! - [`MemoryBus`] — in-process, for unit tests and single-node development.
//! - [`NatsBus`] — NATS/JetStream, for production multi-node clusters.
//!
//! All consumers (scheduler, supervisor, API) program against the [`EventBus`]
//! trait, so the transport is swappable without touching business logic.
//!
//! # Subject namespace
//!
//! ```text
//! minga.<tenant>.node.{id}.status     JetStream   manager-owned node status events
//! minga.<tenant>.node.{id}.event      JetStream   node lifecycle events
//! minga.<tenant>.task.{id}.status     JetStream   manager-owned task status events
//! minga.<tenant>.task.{id}.event      JetStream   task lifecycle events
//! minga.<tenant>.log.node.{id}.{task} JetStream   container log chunks
//! $KV.MINGA_ASSIGN.<tenant>.node.{id}.> KV         manager-authored assignments
//! $KV.MINGA_LEASES.<tenant>.lease.node.{id} KV     node liveness leases
//! $KV.MINGA_STATUS_<tenant>.node.{id}.task.{task} KV actual task status
//! minga.<tenant>.ctl.node.{id}.ping   core NATS   health probe [req/reply]
//! minga.<tenant>.ctl.node.{id}.drain  core NATS   drain request [req/reply]
//! ```
//!
//!
//! Use the [`subjects`] module helpers to build subject strings.

pub mod memory;
pub mod nats;
pub mod subjects;
pub mod tls;

use std::collections::HashSet;
use std::pin::Pin;
use std::time::Duration;

use async_trait::async_trait;
use futures::Stream;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use memory::MemoryBus;
pub use nats::{api_level_warning, NatsBus};

/// Default JetStream file store cap, matching the sidecar's `max_file_store`
/// (issue #261).
pub(crate) const DEFAULT_MAX_FILE_STORE: i64 = 8 * 1024 * 1024 * 1024;
/// What one tenant reserves of the file store: its logs (512 MiB), usage
/// (512 MiB) and audit (64 MiB) streams. The per-tenant KV buckets have no
/// `max_bytes` and stay small, so they are not part of the reservation.
pub(crate) const TENANT_STREAM_RESERVATION: i64 = 2 * 512 * 1024 * 1024 + 64 * 1024 * 1024;
/// What the shared streams reserve regardless of tenant count: the legacy
/// `MINGA_LOGS` (512 MiB) and `MINGA_EVENTS` (512 MiB).
pub(crate) const SHARED_STREAM_RESERVATION: i64 = 1024 * 1024 * 1024;

// ---------------------------------------------------------------------------
// Errors
// ---------------------------------------------------------------------------

#[derive(Debug, Error)]
pub enum BusError {
    #[error("connection error: {0}")]
    Connection(String),

    #[error("publish error: {0}")]
    Publish(String),

    #[error("subscribe error: {0}")]
    Subscribe(String),

    #[error("kv error: {0}")]
    Kv(String),

    #[error("lease error: {0}")]
    Lease(String),

    #[error("request timed out after {0:?}")]
    Timeout(Duration),

    #[error("no responder for subject `{0}`")]
    NoResponder(String),

    #[error("serialization error: {0}")]
    Serialization(String),

    /// A tenant lifecycle step names an incarnation that no longer owns the
    /// tenant's bus resources (issue #203). Refused, not retried: the caller
    /// acts for a tenant that was deleted or replaced.
    #[error("tenant lifecycle fenced: {0}")]
    Fenced(String),

    /// A new tenant's stream reservations would exceed the JetStream file
    /// store cap, so creation is refused before any stream is made (issue
    /// #261). The message names the store size and the total reserved.
    #[error("jetstream file store capacity: {0}")]
    Capacity(String),

    #[error("bus error: {0}")]
    Other(String),
}

pub type Result<T> = std::result::Result<T, BusError>;

/// Who owns a tenant's bus resources: one marker per tenant ID, written with
/// compare-and-set so managers on one bus agree (issue #203).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TenantMarker {
    /// The `Tenant::generation` the resources were provisioned for.
    pub generation: u64,
    /// A delete owns the resources and no create or provisioning may start.
    pub deleting: bool,
    /// When the marker was last written, unix milliseconds.
    pub since_unix_ms: u64,
}

/// How long a claim with no tenant record may stand before a delete treats it
/// as abandoned: a create is a few bus calls and one Raft write.
pub const ORPHAN_CLAIM_AFTER: Duration = Duration::from_secs(120);

/// A marker and the revision it was read at.
pub(crate) type Marked = Option<(TenantMarker, u64)>;

/// What a claim must write: nothing when the same incarnation already holds
/// the ID, or a new Active marker.
pub(crate) fn plan_claim(tenant_id: &str, marker: &Marked, generation: u64) -> Result<bool> {
    match marker {
        None => Ok(true),
        Some((m, _)) if m.generation == generation && !m.deleting => Ok(false),
        Some((m, _)) => Err(BusError::Fenced(format!(
            "tenant {tenant_id} is held by generation {}{}, not {generation}",
            m.generation,
            if m.deleting { " (being deleted)" } else { "" },
        ))),
    }
}

/// What a delete start must write: `Ok(None)` when there is nothing to
/// delete, else the generation and the revision to replace (`None` creates).
pub(crate) fn plan_delete(
    tenant_id: &str,
    marker: &Marked,
    expected: Option<u64>,
    resources_exist: bool,
    now_unix_ms: u64,
) -> Result<Option<(u64, Option<u64>)>> {
    let Some((m, revision)) = marker else {
        // No marker: a tenant from before markers, or a leftover.
        return Ok((expected.is_some() || resources_exist).then_some((expected.unwrap_or(0), None)));
    };
    if let Some(expected) = expected {
        // Exact: 0 is the incarnation from before generations, not a wildcard.
        if expected != m.generation {
            return Err(BusError::Fenced(format!(
                "tenant {tenant_id} generation {expected} is not the one on the bus ({})",
                m.generation
            )));
        }
    } else if !m.deleting {
        let age = now_unix_ms.saturating_sub(m.since_unix_ms);
        if age < ORPHAN_CLAIM_AFTER.as_millis() as u64 {
            // Another manager may be creating it right now.
            return Ok(None);
        }
    }
    Ok(Some((m.generation, Some(*revision))))
}

/// Proof that this caller holds a tenant's delete: the marker revision it
/// wrote. Taking the delete over writes a new revision and fences the old holder.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeleteFence {
    pub generation: u64,
    pub revision: u64,
}

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// An event on the bus (append-only fact).
#[derive(Debug, Clone)]
pub struct BusEvent {
    pub subject: String,
    pub payload: Vec<u8>,
    /// Unix timestamp in milliseconds.
    pub timestamp: u64,
}

/// A key-value change notification.
#[derive(Debug, Clone)]
pub struct KvEvent {
    pub key: String,
    /// `None` means the key was deleted or expired.
    pub value: Option<Vec<u8>>,
    pub op: KvOp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvOp {
    Put,
    Delete,
}

/// An incoming request (for request/reply pattern).
#[derive(Debug, Clone)]
pub struct BusRequest {
    /// Subject to reply to.
    pub reply_subject: String,
    pub payload: Vec<u8>,
}

/// One body-free accounting record for a completed agent-model request.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageEvent {
    pub request_id: String,
    pub tenant_id: String,
    pub service_id: String,
    pub task_id: String,
    pub customer_id: String,
    pub route: String,
    pub requested_model: String,
    pub answered_model: String,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_hit: bool,
    pub latency_ms: u64,
    pub status: u16,
    pub occurred_at_unix_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cost_micros: Option<u64>,
}

/// Totals that contain no customer, task, request, or service identifiers.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct UsageTotals {
    pub request_count: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cost_micros: u64,
}
pub(crate) fn valid_subject_token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

pub(crate) fn usage_subject(tenant_id: &str, service_id: &str) -> Result<String> {
    if !valid_subject_token(tenant_id) || service_id.is_empty() || service_id.len() > 400 {
        return Err(BusError::Other(
            "usage tenant or service ID is invalid".to_string(),
        ));
    }
    let service_token = if valid_subject_token(service_id) {
        service_id.to_owned()
    } else {
        // A fixed-length digest keeps any service ID inside one subject token.
        use sha2::Digest as _;
        use std::fmt::Write as _;
        let digest = sha2::Sha256::digest(service_id.as_bytes());
        let mut token = String::with_capacity(3 + 32);
        token.push_str("id-");
        for byte in &digest[..16] {
            write!(token, "{byte:02x}").expect("writing to String cannot fail");
        }
        token
    };
    Ok(format!("minga.{tenant_id}.usage.{service_token}"))
}

/// Stream of events.
pub type EventStream = Pin<Box<dyn Stream<Item = BusEvent> + Send>>;

/// Stream of KV change notifications.
pub type KvStream = Pin<Box<dyn Stream<Item = KvEvent> + Send>>;

/// Stream of incoming requests.
pub type RequestStream = Pin<Box<dyn Stream<Item = BusRequest> + Send>>;

pub(crate) fn assignment_prefix_matches(prefix: &str, key: &str) -> bool {
    if prefix.is_empty() || prefix.ends_with('.') {
        key.starts_with(prefix)
    } else {
        key == prefix
    }
}

pub(crate) fn assignment_watch_filter(prefix: &str) -> String {
    if prefix.is_empty() || prefix.ends_with('.') {
        format!("{prefix}>")
    } else {
        prefix.to_string()
    }
}

/// Stream of log entries.
pub type LogEventStream = Pin<Box<dyn Stream<Item = LogEntry> + Send>>;

/// A single log entry from a task (container stdout/stderr or agent output).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct LogEntry {
    pub task_id: String,
    pub stream: LogStream,
    pub data: Vec<u8>,
    /// Unix timestamp in milliseconds.
    pub timestamp: u64,
}

impl LogEntry {
    pub fn stdout(task_id: &str, data: impl Into<Vec<u8>>) -> Self {
        Self {
            task_id: task_id.to_string(),
            stream: LogStream::Stdout,
            data: data.into(),
            timestamp: now_millis(),
        }
    }

    pub fn stderr(task_id: &str, data: impl Into<Vec<u8>>) -> Self {
        Self {
            task_id: task_id.to_string(),
            stream: LogStream::Stderr,
            data: data.into(),
            timestamp: now_millis(),
        }
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        bincode::serde::encode_to_vec(self, bincode::config::standard())
            .map_err(|e| BusError::Serialization(e.to_string()))
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (entry, _) = bincode::serde::decode_from_slice(bytes, bincode::config::standard())
            .map_err(|e| BusError::Serialization(e.to_string()))?;
        Ok(entry)
    }
}

/// Which output stream a log entry came from.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum LogStream {
    Stdout,
    Stderr,
}

impl std::fmt::Display for LogStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            LogStream::Stdout => write!(f, "stdout"),
            LogStream::Stderr => write!(f, "stderr"),
        }
    }
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

// ---------------------------------------------------------------------------
// Status reports (actual state, carried over the bus)
// ---------------------------------------------------------------------------

/// Actual state of a task, reported by the node supervisor over the bus.
///
/// This is the **actual** state — distinct from `TaskState` in `minga-state`,
/// which represents **desired** state in Raft. The supervisor publishes this
/// to the `MINGA_STATUS` KV bucket; the scheduler reads it for placement
/// decisions.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct TaskStatusReport {
    pub task_id: String,
    pub node_id: u64,
    pub state: TaskActualState,
    pub container_id: Option<String>,
    /// Unix timestamp in milliseconds.
    pub observed_at: u64,
    pub restarts: u32,
    pub last_error: Option<String>,
    pub last_exit_code: Option<i32>,
    /// Unix timestamp in seconds.
    pub running_since_unix: Option<u64>,
}

#[derive(Deserialize)]
struct LegacyTaskStatusReport {
    task_id: String,
    node_id: u64,
    state: TaskActualState,
    container_id: Option<String>,
    observed_at: u64,
}

impl TaskStatusReport {
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        bincode::serde::encode_to_vec(self, bincode::config::standard())
            .map_err(|e| BusError::Serialization(e.to_string()))
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        if let Ok((report, _)) =
            bincode::serde::decode_from_slice::<Self, _>(bytes, bincode::config::standard())
        {
            return Ok(report);
        }
        let (legacy, _) = bincode::serde::decode_from_slice::<LegacyTaskStatusReport, _>(
            bytes,
            bincode::config::standard(),
        )
        .map_err(|e| BusError::Serialization(e.to_string()))?;
        Ok(Self {
            task_id: legacy.task_id,
            node_id: legacy.node_id,
            state: legacy.state,
            container_id: legacy.container_id,
            observed_at: legacy.observed_at,
            restarts: 0,
            last_error: None,
            last_exit_code: None,
            running_since_unix: (legacy.state == TaskActualState::Running)
                .then_some(legacy.observed_at / 1_000),
        })
    }
}

/// Actual state of a task (reported by the node, not stored in Raft).
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub enum TaskActualState {
    Starting,
    Running,
    Stopped,
    Failed,
}

/// Actual state of a node, reported by the node supervisor over the bus.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NodeStatusReport {
    pub node_id: u64,
    pub running_tasks: usize,
    /// Unix timestamp in milliseconds.
    pub observed_at: u64,
}

impl NodeStatusReport {
    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        bincode::serde::encode_to_vec(self, bincode::config::standard())
            .map_err(|e| BusError::Serialization(e.to_string()))
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let (report, _) = bincode::serde::decode_from_slice(bytes, bincode::config::standard())
            .map_err(|e| BusError::Serialization(e.to_string()))?;
        Ok(report)
    }
}

/// A bounded metadata-only audit record. Payloads and secret values do not belong here.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AuditRecord {
    pub tenant_id: String,
    pub actor: String,
    pub action: String,
    pub resource_path: String,
    pub occurred_at_unix: u64,
}

// ---------------------------------------------------------------------------
// Trait
// ---------------------------------------------------------------------------

/// The event bus: events, assignments, status, liveness, and request/reply.
///
/// All methods are async and the trait is dyn-compatible (`Arc<dyn EventBus>`).
#[async_trait]
pub trait EventBus: Send + Sync {
    // -- Events (append-only, durable) ---------------------------------------

    /// Publish an event to a subject. Durable in production (JetStream).
    async fn publish_event(&self, subject: &str, payload: &[u8]) -> Result<()>;

    /// Subscribe to events matching any of the given subject patterns.
    /// Patterns support `*` (one token) and `>` (many tokens) wildcards.
    async fn subscribe_events(&self, patterns: &[&str]) -> Result<EventStream>;
    async fn append_audit(&self, record: AuditRecord) -> Result<()>;
    async fn list_audit(&self, tenant_id: &str, limit: usize) -> Result<Vec<AuditRecord>>;
    async fn publish_tenant_event(
        &self,
        tenant_id: &str,
        subject: &str,
        payload: &[u8],
    ) -> Result<()>;
    async fn subscribe_tenant_events(&self, tenant_id: &str) -> Result<EventStream>;
    /// Read at most `limit` retained events from one tenant's event subjects,
    /// oldest first. A zero limit returns no events.
    async fn tenant_event_history(&self, tenant_id: &str, limit: usize) -> Result<Vec<BusEvent>>;
    async fn configure_tenant_quota(
        &self,
        tenant_id: &str,
        quotas: &minga_state::types::TenantQuotas,
    ) -> Result<()>;
    /// Whether the tenant still owns a stream or bucket on the bus, so a
    /// tenant is not created over a previous owner's data. A bus that keeps
    /// nothing per tenant has none.
    async fn tenant_resources_exist(&self, _tenant_id: &str) -> Result<bool> {
        Ok(false)
    }
    /// Deletes everything the tenant has on the bus, whoever owns it. Safe to
    /// repeat. Tenant lifecycle code uses [`EventBus::delete_tenant_incarnation`].
    async fn delete_tenant_resources(&self, _tenant_id: &str) -> Result<()> {
        Ok(())
    }
    /// Claims the tenant ID for one incarnation before its resources exist.
    /// Refused with [`BusError::Fenced`] while any other incarnation, or a
    /// delete, holds the ID. Repeating the same claim is a no-op.
    async fn claim_tenant(&self, _tenant_id: &str, _generation: u64) -> Result<()> {
        Ok(())
    }
    /// Refuses a new tenant whose stream reservations would exceed the
    /// JetStream file store cap, with [`BusError::Capacity`] naming the store
    /// size and the total reserved (issue #261). Called on the create path
    /// only, never when an existing tenant is re-provisioned at startup. A
    /// bus with no file store has no cap.
    async fn check_tenant_capacity(&self, _tenant_id: &str) -> Result<()> {
        Ok(())
    }
    /// Sets the file store cap the capacity check compares against. Only a
    /// manager has one; the default is a no-op. Does not change the server's
    /// own `max_file_store`, which the operator sets on the NATS server (or
    /// raises through the sidecar's `--nats-max-file-store`).
    fn set_max_file_store(&self, _bytes: i64) {}
    /// Takes the delete of a tenant. `generation` is the one in the tenant
    /// record, or `None` when the record is gone and this is a retry. Returns
    /// `None` when there is nothing this caller may delete. A repeat takes the
    /// delete over and fences whoever held it.
    async fn begin_tenant_delete(
        &self,
        _tenant_id: &str,
        _generation: Option<u64>,
    ) -> Result<Option<DeleteFence>> {
        Ok(None)
    }
    /// Gives the tenant back, live, when the holder of `fence` learns that the
    /// delete is refused and nothing was removed. A holder that was taken over
    /// gets [`BusError::Fenced`] and changes nothing.
    async fn abort_tenant_delete(&self, _tenant_id: &str, _fence: DeleteFence) -> Result<()> {
        Ok(())
    }
    /// Deletes what the tenant has on the bus for the holder of `fence`, and
    /// releases the ID. Every step checks the fence first, so a holder that
    /// was taken over stops with [`BusError::Fenced`] instead of deleting the
    /// resources of whoever came after.
    async fn delete_tenant_incarnation(&self, _tenant_id: &str, _fence: DeleteFence) -> Result<()> {
        Ok(())
    }

    async fn put_assignment(&self, key: &str, value: &[u8]) -> Result<()>;
    async fn get_assignment(&self, key: &str) -> Result<Option<Vec<u8>>>;
    async fn list_assignments(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>>;
    async fn delete_assignment(&self, key: &str) -> Result<()>;
    /// Watch current and future assignments matching a prefix ending in `.`; otherwise the exact key.
    async fn watch_assignments(&self, prefix: &str) -> Result<KvStream>;

    // -- Status (latest-value KV) -------------------------------------------

    /// Store the latest status value for a key. Overwrites previous value.
    async fn put_status(&self, key: &str, value: &[u8]) -> Result<()>;

    /// Get the latest status value for a key, or `None` if not set.
    async fn get_status(&self, key: &str) -> Result<Option<Vec<u8>>>;

    /// List all current status entries as (key, value) pairs.
    ///
    /// This is a snapshot of the latest value per key, not a stream.
    async fn list_status(&self) -> Result<Vec<(String, Vec<u8>)>>;

    /// Watch for changes to any status key.
    async fn watch_status(&self) -> Result<KvStream>;
    /// Tenant-scoped status API. Workers are restricted to their authenticated tenant.
    async fn put_tenant_status(&self, tenant_id: &str, key: &str, value: &[u8]) -> Result<()>;
    async fn get_tenant_status(&self, tenant_id: &str, key: &str) -> Result<Option<Vec<u8>>>;
    async fn list_tenant_status(&self, tenant_id: &str) -> Result<Vec<(String, Vec<u8>)>>;
    async fn list_all_tenant_status(
        &self,
        tenant_ids: &[String],
    ) -> Result<Vec<(String, String, Vec<u8>)>>;

    // -- Liveness (server-expiring leases) -----------------------------------

    /// Refresh a node lease, carrying the node's registration payload.
    async fn refresh_lease(&self, node_id: u64, registration: &[u8]) -> Result<()>;
    /// Refresh a lease scoped to a tenant and node.
    async fn refresh_tenant_lease(
        &self,
        tenant_id: &str,
        node_id: u64,
        registration: &[u8],
    ) -> Result<()> {
        let _ = tenant_id;
        self.refresh_lease(node_id, registration).await
    }

    /// Check whether a node's lease exists in the specified tenant.
    async fn is_alive(&self, node_id: u64) -> Result<bool>;
    async fn is_tenant_node_alive(&self, tenant_id: &str, node_id: u64) -> Result<bool> {
        let _ = tenant_id;
        self.is_alive(node_id).await
    }

    /// Return all live node IDs (legacy default-tenant view).
    async fn list_alive_nodes(&self) -> Result<HashSet<u64>>;
    async fn list_tenant_alive_nodes(&self) -> Result<HashSet<(String, u64)>> {
        Ok(self
            .list_alive_nodes()
            .await?
            .into_iter()
            .map(|node_id| (minga_state::types::DEFAULT_TENANT_ID.to_owned(), node_id))
            .collect())
    }

    /// Watch lease changes, including the current lease entries.
    async fn watch_leases(&self) -> Result<KvStream>;
    // -- Request / Reply (synchronous control) -------------------------------

    /// Send a request and wait for a reply, with a timeout.
    async fn request(&self, subject: &str, payload: &[u8], timeout: Duration) -> Result<Vec<u8>>;

    /// Subscribe to requests on a subject. Returns a stream of incoming requests.
    async fn subscribe_requests(&self, subject: &str) -> Result<RequestStream>;

    /// Push a signed NATS account JWT to the full account resolver.
    ///
    /// The manager must authenticate through its configured SYS-account
    /// connection. An absent resolver acknowledgement is an error.
    async fn update_account_claim(&self, account_jwt: &str) -> Result<()>;

    /// Atomically admit one API request in a tenant's shared rate window.
    async fn check_tenant_request_quota(
        &self,
        tenant_id: &str,
        window_start: u64,
        limit: u64,
    ) -> Result<bool>;

    /// Persist one usage event on the tenant's durable JetStream stream.
    async fn publish_usage(&self, event: &UsageEvent) -> Result<()>;

    /// Read matching usage rows within a tenant and bound the response.
    async fn usage_events(
        &self,
        tenant_id: &str,
        since_unix_ms: u64,
        customer: Option<&str>,
        limit: usize,
    ) -> Result<Vec<UsageEvent>>;

    /// Aggregate usage by tenant without returning customer-level records.
    async fn usage_totals(&self, since_unix_ms: u64) -> Result<Vec<(String, UsageTotals)>>;
    /// Send a reply to a request.
    async fn reply(&self, reply_subject: &str, payload: &[u8]) -> Result<()>;

    // -- Logs (append-only, per-task) ----------------------------------------

    async fn publish_log(&self, task_id: &str, entry: &LogEntry) -> Result<()>;

    /// Publish a log entry with its originating node ID. Worker clients are
    /// restricted to their own node; managers publish on behalf of workers.
    async fn publish_node_log(&self, node_id: u64, task_id: &str, entry: &LogEntry) -> Result<()>;
    async fn publish_tenant_node_log(
        &self,
        tenant_id: &str,
        node_id: u64,
        task_id: &str,
        entry: &LogEntry,
    ) -> Result<()>;

    /// Subscribe to log entries published **after** this call.
    ///
    /// This is a live tail: it does not replay previously published entries.
    /// Use [`EventBus::log_history`] to read the retained backlog.
    async fn subscribe_logs(&self, task_id: &str) -> Result<LogEventStream>;
    async fn subscribe_tenant_logs(&self, tenant_id: &str, task_id: &str)
        -> Result<LogEventStream>;

    /// Returns up to `tail` of the most recently published log entries for a
    /// task (or for `*`, across all tasks), oldest first.
    ///
    /// `tail == 0` means "all retained entries", bounded by the transport's
    /// retention limits.
    async fn log_history(&self, task_id: &str, tail: usize) -> Result<Vec<LogEntry>>;
    async fn tenant_log_history(
        &self,
        tenant_id: &str,
        task_id: &str,
        tail: usize,
    ) -> Result<Vec<LogEntry>>;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_status_decodes_pre_extension_reports() {
        #[derive(Serialize)]
        struct PriorTaskStatusReport {
            task_id: String,
            node_id: u64,
            state: TaskActualState,
            container_id: Option<String>,
            observed_at: u64,
        }

        let prior = PriorTaskStatusReport {
            task_id: "svc.1".into(),
            node_id: 7,
            state: TaskActualState::Running,
            container_id: Some("container-1".into()),
            observed_at: 123_000,
        };
        let bytes = bincode::serde::encode_to_vec(&prior, bincode::config::standard()).unwrap();
        let report = TaskStatusReport::from_bytes(&bytes).unwrap();

        assert_eq!(report.task_id, "svc.1");
        assert_eq!(report.node_id, 7);
        assert_eq!(report.state, TaskActualState::Running);
        assert_eq!(report.container_id.as_deref(), Some("container-1"));
        assert_eq!(report.observed_at, 123_000);
        assert_eq!(report.restarts, 0);
        assert_eq!(report.last_error, None);
        assert_eq!(report.last_exit_code, None);
        assert_eq!(report.running_since_unix, Some(123));
    }
    #[test]
    fn assignment_watch_uses_exact_keys_or_dot_terminated_prefixes() {
        assert!(assignment_prefix_matches("node.7.task.", "node.7.task.api"));
        assert!(!assignment_prefix_matches(
            "node.7.task.",
            "node.8.task.api"
        ));
        assert!(assignment_prefix_matches("node.7.wg", "node.7.wg"));
        assert!(!assignment_prefix_matches("node.7.wg", "node.7.wg.extra"));
        assert_eq!(assignment_watch_filter("node.7.task."), "node.7.task.>");
        assert_eq!(assignment_watch_filter("node.7.wg"), "node.7.wg");
    }

    #[test]
    fn usage_subject_is_tenant_and_service_qualified() {
        assert_eq!(
            usage_subject("tenant-a", "svc_1").unwrap(),
            "minga.tenant-a.usage.svc_1"
        );
        assert!(usage_subject("tenant.a", "svc").is_err());
        let hashed = usage_subject("tenant-a", "svc.1").unwrap();
        assert!(hashed.starts_with("minga.tenant-a.usage.id-"));
        assert_eq!(hashed.len(), "minga.tenant-a.usage.id-".len() + 32);
        assert_eq!(
            usage_subject("tenant-a", &"x.".repeat(200)).unwrap().len(),
            hashed.len()
        );
        assert_ne!(hashed, usage_subject("tenant-a", "svc.2").unwrap());
    }
}
