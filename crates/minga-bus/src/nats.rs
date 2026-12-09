//! NATS/JetStream [`EventBus`] implementation.
//!
//! Production transport. Connects to a NATS server (sidecar or external),
//! creates streams and KV buckets idempotently, and implements the full
//! [`EventBus`] trait over JetStream streams, KV buckets, and core NATS
//! request/reply.
//!
//! # Streams
//!
//! | Stream | Subjects | Retention | Purpose |
//! |---|---|---|---|
//! | `MINGA_EVENTS` | `minga.*.node.>`, `minga.*.task.>`, `minga.*.egress.>` | Limits (MaxBytes 512 MiB, 72h) | Manager-published lifecycle events |
//! | `MINGA_LOGS_<tenant>` | `minga.<tenant>.log.>` | Tenant quota | Worker log chunks |
//! | `MINGA_AUDIT_<tenant>` | `minga.<tenant>.audit` | Tenant quota | Tenant audit records |
//! | `MINGA_LOGS` | `legacy.minga.log.>` | Legacy retention | Old unscoped log records; no new writes |
//! | `MINGA_COMMANDS` | `legacy.minga.ctl.node.>` | Left from 1.2.0 | Only in an upgraded store; moved, never read |
//!
//! # File store capacity
//!
//! The JetStream file store is a fixed-size disk budget shared with Raft and
//! containerd. Each tenant reserves [`crate::TENANT_STREAM_RESERVATION`] (its
//! logs, usage and audit streams) on top of the shared
//! [`crate::SHARED_STREAM_RESERVATION`] (`MINGA_LOGS` + `MINGA_EVENTS`).
//! Creating a tenant whose reservation would exceed the cap set with
//! [`NatsBus::set_max_file_store`] is refused with [`BusError::Capacity`]
//! before any stream is created (issue #261), so the supported tenant count
//! is `(cap − shared) / per-tenant`: 6 tenants at the 8 GiB default.
//!
//! # KV buckets
//!
//! | Bucket | Keys | Purpose |
//! |---|---|---|
//! | `MINGA_ASSIGN_<tenant>` | `<tenant>.node.{id}.task.{id}`, `.net.{id}`, `.ingress.*`, `.wg` | Manager-authored node assignments, one bucket per tenant |
//! | `MINGA_LEASES` | `<tenant>.lease.node.{id}` | Tenant-scoped, server-expiring registration lease |
//! | `MINGA_STATUS_<tenant>` | `node.{id}.task.{id}` | Tenant-scoped actual task status |
//! | `MINGA_USAGE_<tenant>`, `MINGA_BUDGET_<tenant>` | Accounting keys | Tenant quota buckets |
//! # High availability
//!
//! Every constructor takes a comma-separated seed list
//! (`tls://nats-1:4222,tls://nats-2:4222,tls://nats-3:4222`) and connects
//! only to those servers, ignoring the ones a server advertises, so a TLS
//! connection never reaches a host the operator did not name. Streams and
//! buckets are created with one replica; [`NatsBus::ensure_replicas`]
//! raises the ones in [`REPLICATED`] on a NATS cluster.

use std::collections::{HashSet, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::consumer::pull::Config as PullConsumerConfig;
use async_nats::jetstream::consumer::{AckPolicy, DeliverPolicy};
use async_nats::jetstream::kv::{Config as KvConfig, Operation as KvOperation};
use async_nats::jetstream::stream::{Config as StreamConfig, RetentionPolicy};
use async_nats::jetstream::AckKind;
use async_nats::jetstream::{self, Context as JetStream};
use async_nats::Client;
use async_nats::HeaderMap;
use async_trait::async_trait;
use bytes::Bytes;
use futures::StreamExt;

use crate::{
    subjects, BusError, BusEvent, BusRequest, EventBus, EventStream, KvEvent, KvOp, KvStream,
    LogEntry, LogEventStream, RequestStream, Result, UsageEvent, UsageTotals,
    DEFAULT_MAX_FILE_STORE, SHARED_STREAM_RESERVATION, TENANT_STREAM_RESERVATION,
};

/// Default lease TTL: 30 seconds.
const DEFAULT_LEASE_TTL: Duration = Duration::from_secs(30);

/// Deliveries before JetStream stops redelivering a message and publishes a
/// `MAX_DELIVERIES` advisory.
const MAX_DELIVER: i64 = 5;

/// Redelivery delays after a missed ack. JetStream uses the first entry as
/// the ack wait and requires fewer entries than [`MAX_DELIVER`].
const REDELIVERY_BACKOFF: [Duration; 4] = [
    Duration::from_secs(30),
    Duration::from_secs(60),
    Duration::from_secs(120),
    Duration::from_secs(300),
];

/// Redelivery delay for a message nak'd after a transient failure.
const NAK_DELAY: Duration = Duration::from_secs(5);

/// Consumer limit set on every KV bucket. nats-server 2.15 otherwise caps a
/// stream at 1,000. shortcut: sized for the T4 target (5,000 workers, two
/// watches each, plus listings) with 10x headroom; raise it if a cluster
/// outgrows that.
const BUCKET_MAX_CONSUMERS: i32 = 100_000;
/// Consumer limit of a tenant's assignment bucket. A worker can create
/// consumers of any name there, and its ACL cannot count them, so this is the
/// most one tenant can make: other tenants' buckets are unaffected.
/// shortcut: two watches each for 2,500 nodes; raise it for a tenant with more.
const TENANT_ASSIGN_MAX_CONSUMERS: i32 = 5_000;
const ASSIGN_STREAM_PREFIX: &str = "KV_MINGA_ASSIGN_";
const EVENT_SUBJECTS: [&str; 3] = ["minga.*.node.>", "minga.*.task.>", "minga.*.egress.>"];
const DEFAULT_TENANT_STREAM_MAX_BYTES: i64 = 512 * 1024 * 1024;
const MAX_TENANT_STREAM_MAX_BYTES: i64 = 10 * 1024 * 1024 * 1024;
/// `MINGA_EVENTS` cap, shared by all tenants: lifecycle events, 72h age.
const MINGA_EVENTS_MAX_BYTES: i64 = 512 * 1024 * 1024;
/// Legacy `MINGA_LOGS` cap, no new writes but still counted against the store.
const MINGA_LOGS_MAX_BYTES: i64 = 512 * 1024 * 1024;
/// Prefix of the per-tenant log streams; counting them counts the tenants.
const TENANT_LOG_STREAM_PREFIX: &str = "MINGA_LOGS_";
const DEFAULT_TENANT_STREAM_MAX_AGE: Duration = Duration::from_secs(24 * 3600);
const MAX_TENANT_STREAM_MAX_AGE: Duration = Duration::from_secs(365 * 24 * 3600);

/// Streams (KV buckets are `KV_`-prefixed streams) that losing one NATS
/// server must not lose. Each tenant's assignment bucket is replicated too. Shared and per-tenant log streams stay at one replica:
/// they are best effort, and edge disks are small.
const REPLICATED: [&str; 3] = ["MINGA_EVENTS", "KV_MINGA_STATUS", "KV_MINGA_LEASES"];

// ---------------------------------------------------------------------------
// NatsBus
// ---------------------------------------------------------------------------

/// A KV bucket as a manager or a worker opens it: a worker holds a stream
/// handle only (`MINGA_LEASES`, and its own tenant's `MINGA_ASSIGN_<tenant>`).
///
/// A worker holds only a stream handle: opening a `Store` costs a STREAM.INFO
/// call, and with `subjects_filter` that call lists every tenant's keys, so
/// the worker ACL does not grant it.
// Two per bus, so the variant size gap costs nothing.
#[allow(clippy::large_enum_variant)]
#[derive(Clone)]
enum SharedKv {
    Manager(jetstream::kv::Store),
    Worker {
        stream: jetstream::stream::Stream<()>,
        prefix: String,
    },
}

impl SharedKv {
    async fn worker(js: &JetStream, bucket: &str) -> Result<Self> {
        let stream = js
            .get_stream_no_info(format!("KV_{bucket}"))
            .await
            .map_err(|error| BusError::Kv(format!("open {bucket}: {error}")))?;
        Ok(Self::Worker {
            stream,
            prefix: format!("$KV.{bucket}."),
        })
    }

    fn prefix(&self) -> &str {
        match self {
            Self::Manager(store) => &store.prefix,
            Self::Worker { prefix, .. } => prefix,
        }
    }

    fn store(&self, operation: &str) -> Result<&jetstream::kv::Store> {
        match self {
            Self::Manager(store) => Ok(store),
            Self::Worker { .. } => Err(BusError::Other(format!(
                "worker bus cannot {operation}: manager-only operation"
            ))),
        }
    }

    async fn get(&self, key: &str) -> std::result::Result<Option<Bytes>, String> {
        let stream = match self {
            Self::Manager(store) => return store.get(key).await.map_err(|e| e.to_string()),
            Self::Worker { stream, .. } => stream,
        };
        match stream
            .direct_get_last_for_subject(format!("{}{key}", self.prefix()))
            .await
        {
            // Delete and purge tombstones, and server markers, mean no value.
            Ok(message) => Ok(match message.headers.get("KV-Operation") {
                Some(op) if op.as_str() != "PUT" => None,
                _ if message.headers.get("Nats-Marker-Reason").is_some() => None,
                _ => Some(message.payload),
            }),
            Err(error) if error.kind() == jetstream::stream::DirectGetErrorKind::NotFound => {
                Ok(None)
            }
            Err(error) => Err(error.to_string()),
        }
    }

    async fn put(
        &self,
        js: &JetStream,
        key: String,
        value: Bytes,
    ) -> std::result::Result<(), String> {
        if let Self::Manager(store) = self {
            return store
                .put(key, value)
                .await
                .map(drop)
                .map_err(|e| e.to_string());
        }
        js.publish(format!("{}{key}", self.prefix()), value)
            .await
            .map_err(|e| e.to_string())?
            .await
            .map(drop)
            .map_err(|e| e.to_string())
    }

    async fn create_consumer(
        &self,
        config: jetstream::consumer::push::OrderedConfig,
    ) -> std::result::Result<
        jetstream::consumer::Consumer<jetstream::consumer::push::OrderedConfig>,
        jetstream::stream::ConsumerError,
    > {
        match self {
            Self::Manager(store) => store.stream.create_consumer(config).await,
            Self::Worker { stream, .. } => stream.create_consumer(config).await,
        }
    }
}

/// NATS/JetStream event bus.
pub struct NatsBus {
    client: Client,
    js: JetStream,
    status_kv: jetstream::kv::Store,
    /// A worker's own tenant's assignment bucket. Managers have none and open
    /// one bucket per tenant on demand, see `assign_kv`.
    worker_assignments_kv: Option<SharedKv>,
    manager_assignments_kv: std::sync::Mutex<std::collections::HashMap<String, SharedKv>>,
    leases_kv: SharedKv,
    api_level: Option<usize>,
    worker_node_id: Option<u64>,
    worker_tenant_id: Option<String>,
    system_client: tokio::sync::OnceCell<Client>,
    /// Tenants whose buckets and streams this connection already set up, so
    /// audited or rate-limited requests do not repeat the JetStream calls.
    /// shortcut: assumes the server does not lose those resources while this
    /// connection lives; evict on a "not found" error if that ever happens.
    ensured_tenants: std::sync::Mutex<std::collections::HashSet<String>>,
    /// File store cap the tenant capacity check compares against. Starts at
    /// [`DEFAULT_MAX_FILE_STORE`]; the manager raises it with
    /// [`NatsBus::set_max_file_store`] when `--nats-max-file-store` is given.
    max_file_store: std::sync::atomic::AtomicI64,
}

/// Turns a KV stream message into a put or delete event.
fn kv_event(prefix_subject: &str, message: &jetstream::Message) -> Option<KvEvent> {
    let key = message.subject.strip_prefix(prefix_subject)?.to_string();
    let deleted = message
        .headers
        .as_ref()
        .and_then(|headers| headers.get("KV-Operation"))
        .is_some_and(|op| matches!(op.as_str(), "DEL" | "PURGE"));
    let (op, value) = if deleted {
        (KvOp::Delete, None)
    } else {
        (KvOp::Put, Some(message.payload.to_vec()))
    };
    Some(KvEvent { key, value, op })
}

/// Visits every well-formed usage record of `tenant_id` at or after
/// `since_unix_ms`. Records are tenant-written, so a malformed or
/// mismatched one is skipped with a warning instead of failing the query.
/// A tenant without a usage stream has no records.
async fn visit_usage(
    js: &JetStream,
    tenant_id: &str,
    since_unix_ms: u64,
    mut visit: impl FnMut(UsageEvent),
) -> Result<()> {
    let name = format!("MINGA_USAGE_{tenant_id}");
    let stream = match js.get_stream(&name).await {
        Ok(stream) => stream,
        Err(error)
            if matches!(
                error.kind(),
                jetstream::context::GetStreamErrorKind::JetStream(ref js_error)
                    if js_error.error_code() == jetstream::ErrorCode::STREAM_NOT_FOUND
            ) =>
        {
            return Ok(());
        }
        Err(error) => return Err(BusError::Subscribe(format!("get {name}: {error}"))),
    };
    // Not `ByStartTime`: it cuts by the server's storage time, and a worker
    // clock ahead of the server would hide events whose own time qualifies.
    // The stream keeps a day at most, and the payload filter below decides.
    let mut consumer = stream
        .create_consumer(PullConsumerConfig {
            filter_subjects: vec![format!("minga.{tenant_id}.usage.>")],
            ack_policy: AckPolicy::None,
            deliver_policy: DeliverPolicy::All,
            ..Default::default()
        })
        .await
        .map_err(|error| BusError::Subscribe(format!("usage consumer: {error}")))?;
    let mut pending = consumer
        .info()
        .await
        .map_err(|error| BusError::Subscribe(format!("usage consumer info: {error}")))?
        .num_pending as usize;
    while pending > 0 {
        let mut batch = consumer
            .fetch()
            .max_messages(pending.min(200))
            .expires(Duration::from_secs(5))
            .messages()
            .await
            .map_err(|error| BusError::Subscribe(format!("usage fetch: {error}")))?;
        let mut received = 0usize;
        while let Some(message) = batch.next().await {
            let message =
                message.map_err(|error| BusError::Subscribe(format!("usage message: {error}")))?;
            received += 1;
            match serde_json::from_slice::<UsageEvent>(&message.payload) {
                Ok(event) if event.tenant_id != tenant_id => {
                    tracing::warn!(
                        tenant = tenant_id,
                        "skipping usage record of another tenant"
                    );
                }
                Ok(event) if event.occurred_at_unix_ms >= since_unix_ms => visit(event),
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(tenant = tenant_id, %error, "skipping malformed usage record");
                }
            }
        }
        if received == 0 {
            break;
        }
        pending = pending.saturating_sub(received);
    }
    Ok(())
}

const MIN_SUPPORTED_JS_API_LEVEL: usize = 4;

/// Returns a warning for a JetStream API level below Minga's supported floor.
pub fn api_level_warning(level: usize, server_version: &str) -> Option<String> {
    (level < MIN_SUPPORTED_JS_API_LEVEL).then(|| {
        format!(
            "NATS server {server_version} reports JetStream API level {level}; \
             Minga requires API level {MIN_SUPPORTED_JS_API_LEVEL} and is tested only on NATS 2.14 and 2.15"
        )
    })
}

impl NatsBus {
    /// The underlying JetStream context.
    ///
    /// Exposed for integration tests and for callers that need direct
    /// JetStream access (stream inspection, admin operations).
    pub fn jetstream(&self) -> &JetStream {
        &self.js
    }

    /// JetStream API level reported by the server at manager startup.
    ///
    /// Workers do not query account info and always return `None`.
    pub fn api_level(&self) -> Option<usize> {
        self.api_level
    }
    /// Configure the dedicated SYS-account connection used for resolver updates.
    pub async fn enable_system_account(
        &self,
        url: &str,
        config: &crate::tls::NatsTlsConfig,
        credentials: &str,
    ) -> Result<()> {
        if self.worker_node_id.is_some() {
            return Err(BusError::Other(
                "worker connections cannot configure a SYS-account client".to_string(),
            ));
        }
        let options = Self::secure_options(url, config, Some(credentials))?;
        Self::ensure_crypto_provider();
        let client =
            async_nats::connect_with_options(seed_list(url), options.ignore_discovered_servers())
                .await
                .map_err(|error| {
                    BusError::Connection(format!("SYS-account TLS connection failed: {error}"))
                })?;
        self.system_client
            .set(client)
            .map_err(|_| BusError::Other("SYS-account connection is already configured".into()))
    }

    async fn read_api_level(js: &JetStream, client: &Client) -> Option<usize> {
        let server_version = client.server_info().version;
        match js.query_account().await {
            Ok(account) => {
                let level = account.requests.level;
                tracing::info!(
                    api_level = level,
                    server_version = %server_version,
                    "JetStream API level"
                );
                if let Some(warning) = api_level_warning(level, &server_version) {
                    tracing::warn!(
                        api_level = level,
                        server_version = %server_version,
                        minimum_api_level = MIN_SUPPORTED_JS_API_LEVEL,
                        warning = %warning,
                        "external NATS server is below the supported JetStream API level"
                    );
                }
                Some(level)
            }
            Err(error) => {
                tracing::warn!(
                    server_version = %server_version,
                    error = %error,
                    minimum_api_level = MIN_SUPPORTED_JS_API_LEVEL,
                    "could not read JetStream API level; Minga is tested only on NATS 2.14 and 2.15"
                );
                None
            }
        }
    }

    /// An ordered consumer on MINGA_ASSIGN filtered to `prefix`, with its
    /// pending count. Its random name is a single ACL-matchable token; the
    /// worker ACL constrains the filter subject to that node's key prefix.
    async fn assignment_consumer(
        &self,
        kv: &SharedKv,
        prefix: &str,
        deliver_policy: DeliverPolicy,
    ) -> Result<(u64, jetstream::consumer::push::Ordered)> {
        let inbox = self.client.new_inbox();
        let name = inbox.rsplit('.').next().unwrap_or_default().to_owned();
        let filter = crate::assignment_watch_filter(prefix);
        let consumer = kv
            .create_consumer(jetstream::consumer::push::OrderedConfig {
                name: Some(name),
                deliver_subject: inbox,
                description: Some("assignment consumer".to_string()),
                filter_subject: format!("{}{filter}", kv.prefix()),
                replay_policy: jetstream::consumer::ReplayPolicy::Instant,
                deliver_policy,
                ..Default::default()
            })
            .await
            .map_err(|error| BusError::Kv(format!("assignment consumer: {error}")))?;
        let pending = consumer.cached_info().num_pending;
        let messages = consumer
            .messages()
            .await
            .map_err(|error| BusError::Kv(format!("assignment messages: {error}")))?;
        Ok((pending, messages))
    }

    /// The tenant an assignment key or prefix belongs to: its first token.
    fn assignment_tenant(key: &str) -> Result<&str> {
        let tenant = key.split('.').next().unwrap_or_default();
        validate_tenant_id(tenant)?;
        Ok(tenant)
    }

    /// The assignment bucket of `tenant_id`. A worker has only its own
    /// tenant's; a manager opens a tenant's on first use and keeps the handle.
    async fn assign_kv(&self, tenant_id: &str) -> Result<SharedKv> {
        validate_tenant_id(tenant_id)?;
        if let Some(kv) = &self.worker_assignments_kv {
            return match self.worker_tenant_id.as_deref() {
                Some(own) if own == tenant_id => Ok(kv.clone()),
                _ => Err(BusError::Kv(
                    "worker cannot access another tenant's assignments".into(),
                )),
            };
        }
        if let Some(kv) = self.manager_assignments_kv.lock().unwrap().get(tenant_id) {
            return Ok(kv.clone());
        }
        self.ensure_tenant_resources(tenant_id).await?;
        let bucket = subjects::assignment_bucket(tenant_id);
        let store = self
            .js
            .get_key_value(&bucket)
            .await
            .map_err(|error| BusError::Kv(format!("open {bucket}: {error}")))?;
        let kv = SharedKv::Manager(store);
        self.manager_assignments_kv
            .lock()
            .unwrap()
            .insert(tenant_id.to_owned(), kv.clone());
        Ok(kv)
    }

    /// The tenants that have an assignment bucket.
    async fn assignment_tenants(&self) -> Result<Vec<String>> {
        let mut names = self.js.stream_names();
        let mut tenants = Vec::new();
        while let Some(name) = names.next().await {
            let name = name.map_err(|error| BusError::Kv(format!("list streams: {error}")))?;
            if let Some(tenant) = name.strip_prefix(ASSIGN_STREAM_PREFIX) {
                tenants.push(tenant.to_owned());
            }
        }
        Ok(tenants)
    }

    async fn list_tenant_assignments(
        &self,
        tenant_id: &str,
        prefix: &str,
    ) -> Result<Vec<(String, Vec<u8>)>> {
        let kv = self.assign_kv(tenant_id).await?;
        let (pending, mut messages) = self
            .assignment_consumer(&kv, prefix, DeliverPolicy::LastPerSubject)
            .await?;
        // Keyed, so a key updated mid-listing yields its latest value once.
        let mut entries = std::collections::BTreeMap::new();
        if pending == 0 {
            return Ok(Vec::new());
        }
        while let Some(message) = messages.next().await {
            let message =
                message.map_err(|error| BusError::Kv(format!("list assignments: {error}")))?;
            let left = message
                .info()
                .map_err(|error| BusError::Kv(format!("assignment info: {error}")))?
                .pending;
            if let Some(event) = kv_event(kv.prefix(), &message) {
                match event.value {
                    Some(value) => entries.insert(event.key, value),
                    None => entries.remove(&event.key),
                };
            }
            if left == 0 {
                break;
            }
        }
        Ok(entries.into_iter().collect())
    }

    /// Raises the [`REPLICATED`] streams and buckets to `replicas` copies.
    ///
    /// Only ever scales up: every node runs this on connect, and a node
    /// left at the default of 1 must not shrink what a manager raised.
    /// `replicas` must not exceed the JetStream servers in the cluster;
    /// the server rejects the update otherwise.
    ///
    /// A freshly formed cluster answers "no suitable peers" until every
    /// server has joined JetStream, so this retries for up to 10 seconds,
    /// like stream setup does.
    pub async fn ensure_replicas(&self, replicas: usize) -> Result<()> {
        if self.worker_node_id.is_some() {
            return Err(BusError::Other(
                "workers cannot change JetStream replica counts".to_string(),
            ));
        }
        const MAX_ATTEMPTS: u32 = 20; // 20 × 500ms = 10s
        for attempt in 1..=MAX_ATTEMPTS {
            match self.raise_replicas(replicas).await {
                Ok(()) => return Ok(()),
                Err(e) if attempt < MAX_ATTEMPTS => {
                    tracing::debug!(attempt, error = %e, "cannot raise replicas yet; retrying");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!("loop returns on success or final failure")
    }

    async fn raise_replicas(&self, replicas: usize) -> Result<()> {
        // The shared streams first, the lease bucket among them, then the
        // tenants' assignment buckets listed after that. A tenant created in
        // between is listed, or reads the raised lease count when it is
        // created (`match_lease_replicas`), so none stays below it.
        self.raise_streams(REPLICATED.iter().map(|name| name.to_string()), replicas)
            .await?;
        let tenant_streams: Vec<String> = self
            .assignment_tenants()
            .await?
            .into_iter()
            .map(|tenant| format!("{ASSIGN_STREAM_PREFIX}{tenant}"))
            .collect();
        self.raise_streams(tenant_streams.into_iter(), replicas)
            .await
    }

    async fn raise_streams(
        &self,
        names: impl Iterator<Item = String>,
        replicas: usize,
    ) -> Result<()> {
        for name in names {
            let name = name.as_str();
            let mut stream = self
                .js
                .get_stream(name)
                .await
                .map_err(|e| BusError::Other(format!("{name}: {e}")))?;
            let mut config = stream
                .info()
                .await
                .map_err(|e| BusError::Other(format!("{name} info: {e}")))?
                .config
                .clone();
            if config.num_replicas >= replicas {
                continue;
            }
            config.num_replicas = replicas;
            self.js
                .update_stream(config)
                .await
                .map_err(|e| BusError::Other(format!("{name} to {replicas} replicas: {e}")))?;
            tracing::info!(stream = name, replicas, "raised stream replicas");
        }
        Ok(())
    }

    fn require_manager(&self, operation: &str) -> Result<()> {
        if self.worker_node_id.is_some() {
            return Err(BusError::Kv(format!("worker identity cannot {operation}")));
        }
        Ok(())
    }

    fn check_worker_key(&self, key: &str) -> Result<()> {
        if let (Some(node_id), Some(tenant_id)) =
            (self.worker_node_id, self.worker_tenant_id.as_deref())
        {
            let task_prefix = subjects::kv_assignment_node_prefix(tenant_id, node_id);
            let ingress_prefix = subjects::kv_assignment_ingress_prefix(tenant_id, node_id);
            if !key.starts_with(&task_prefix) && !key.starts_with(&ingress_prefix) {
                return Err(BusError::Kv(format!(
                    "worker {tenant_id}/{node_id} cannot access assignment/status key {key}"
                )));
            }
        }
        Ok(())
    }

    fn check_worker_prefix(&self, prefix: &str) -> Result<()> {
        if let (Some(node_id), Some(tenant_id)) =
            (self.worker_node_id, self.worker_tenant_id.as_deref())
        {
            let task_prefix = subjects::kv_assignment_node_prefix(tenant_id, node_id);
            let ingress_prefix = subjects::kv_assignment_ingress_prefix(tenant_id, node_id);
            let network_prefix = subjects::kv_assignment_node_network_prefix(tenant_id, node_id);
            if prefix != task_prefix && prefix != ingress_prefix && prefix != network_prefix {
                return Err(BusError::Kv(format!(
                    "worker {tenant_id}/{node_id} may list only its own assignments"
                )));
            }
        }
        Ok(())
    }

    fn check_worker_watch(&self, prefix: &str) -> Result<()> {
        if let (Some(node_id), Some(tenant_id)) =
            (self.worker_node_id, self.worker_tenant_id.as_deref())
        {
            let task_prefix = subjects::kv_assignment_node_prefix(tenant_id, node_id);
            let ingress_prefix = subjects::kv_assignment_ingress_prefix(tenant_id, node_id);
            let wireguard_key = format!("{tenant_id}.node.{node_id}.wg");
            let network_prefix = subjects::kv_assignment_node_network_prefix(tenant_id, node_id);
            if prefix != task_prefix
                && prefix != ingress_prefix
                && prefix != wireguard_key
                && prefix != network_prefix
            {
                return Err(BusError::Kv(format!(
                    "worker {tenant_id}/{node_id} may watch only its own assignments"
                )));
            }
        }
        Ok(())
    }

    pub async fn ensure_tenant_resources(&self, tenant_id: &str) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("initialize tenant bus resources")?;
        if self.ensured_tenants.lock().unwrap().contains(tenant_id) {
            return Ok(());
        }
        // On a freshly formed cluster a stream answers `503 no responders`
        // until it has elected a leader (#284). A manager that starts in
        // that window retries instead of failing, like `ensure_replicas`.
        const MAX_ATTEMPTS: u32 = 20; // 20 × 500ms = 10s
        for attempt in 1..=MAX_ATTEMPTS {
            match self.ensure_tenant_resources_once(tenant_id).await {
                Ok(()) => return Ok(()),
                Err(e) if attempt < MAX_ATTEMPTS && is_stream_leaderless(&e) => {
                    tracing::debug!(
                        attempt,
                        tenant_id,
                        error = %e,
                        "stream leader not elected yet; retrying"
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => return Err(e),
            }
        }
        unreachable!("loop returns on success or final failure")
    }

    async fn ensure_tenant_resources_once(&self, tenant_id: &str) -> Result<()> {
        // Provisioning needs a tenant that is not being deleted, and no
        // other incarnation's claim to change. A tenant with no marker (from
        // before markers, or a stale write after a delete) gets generation 0.
        match self.read_marker(tenant_id).await? {
            Some((marker, _)) if marker.deleting => {
                return Err(BusError::Fenced(format!(
                    "tenant {tenant_id} is being deleted; refusing to provision it"
                )))
            }
            Some(_) => {}
            None => match self.write_marker(tenant_id, 0, false, None).await {
                Ok(_) => {}
                Err(BusError::Fenced(_)) => {
                    // A concurrent claim or delete won: re-read and judge it.
                    if self
                        .read_marker(tenant_id)
                        .await?
                        .is_some_and(|(marker, _)| marker.deleting)
                    {
                        return Err(BusError::Fenced(format!(
                            "tenant {tenant_id} is being deleted; refusing to provision it"
                        )));
                    }
                }
                Err(error) => return Err(error),
            },
        }
        let assign_bucket = subjects::assignment_bucket(tenant_id);
        Self::setup_kv_with_cap(
            &self.js,
            &assign_bucket,
            Duration::ZERO,
            TENANT_ASSIGN_MAX_CONSUMERS,
        )
        .await?;
        // A tenant created after `ensure_replicas` would otherwise keep one copy.
        self.match_lease_replicas(&format!("KV_{assign_bucket}"))
            .await?;
        for (bucket, age) in [
            (format!("MINGA_STATUS_{tenant_id}"), Duration::ZERO),
            (
                format!("MINGA_USAGE_{tenant_id}"),
                Duration::from_secs(24 * 3600),
            ),
            (format!("MINGA_BUDGET_{tenant_id}"), Duration::ZERO),
        ] {
            let _ = Self::setup_kv(&self.js, &bucket, age).await?;
        }
        let logs_name = format!("MINGA_LOGS_{tenant_id}");
        self.js
            .get_or_create_stream(StreamConfig {
                name: logs_name.clone(),
                subjects: vec![subjects::tenant_log_wildcard(tenant_id)],
                retention: RetentionPolicy::Limits,
                max_bytes: DEFAULT_TENANT_STREAM_MAX_BYTES,
                max_age: Duration::from_secs(24 * 3600),
                ..Default::default()
            })
            .await
            .map_err(|error| BusError::Other(format!("{logs_name}: {error}")))?;
        let audit_name = format!("MINGA_AUDIT_{tenant_id}");
        self.js
            .get_or_create_stream(StreamConfig {
                name: audit_name.clone(),
                subjects: vec![format!("minga.{tenant_id}.audit")],
                retention: RetentionPolicy::Limits,
                max_bytes: 64 * 1024 * 1024,
                max_age: Duration::from_secs(365 * 24 * 3600),
                ..Default::default()
            })
            .await
            .map_err(|error| BusError::Other(format!("{audit_name}: {error}")))?;
        let usage_name = format!("MINGA_USAGE_{tenant_id}");
        self.js
            .get_or_create_stream(StreamConfig {
                name: usage_name.clone(),
                subjects: vec![format!("minga.{tenant_id}.usage.>")],
                retention: RetentionPolicy::Limits,
                max_bytes: DEFAULT_TENANT_STREAM_MAX_BYTES,
                max_age: DEFAULT_TENANT_STREAM_MAX_AGE,
                duplicate_window: Duration::from_secs(120),
                ..Default::default()
            })
            .await
            .map_err(|error| BusError::Other(format!("{usage_name}: {error}")))?;
        self.ensured_tenants
            .lock()
            .unwrap()
            .insert(tenant_id.to_owned());
        Ok(())
    }
    /// Every stream a tenant owns on the bus (a KV bucket is the stream
    /// `KV_<bucket>`). The shared buckets and `MINGA_EVENTS` hold the rest of
    /// its data, see `delete_tenant_resources`.
    fn tenant_streams(tenant_id: &str) -> [String; 7] {
        [
            format!("MINGA_LOGS_{tenant_id}"),
            format!("MINGA_AUDIT_{tenant_id}"),
            format!("MINGA_USAGE_{tenant_id}"),
            format!("KV_MINGA_STATUS_{tenant_id}"),
            format!("KV_MINGA_USAGE_{tenant_id}"),
            format!("KV_MINGA_BUDGET_{tenant_id}"),
            format!("KV_{}", subjects::assignment_bucket(tenant_id)),
        ]
    }

    async fn stream_exists(&self, name: &str) -> Result<bool> {
        // Not `get_stream_no_info`: that never asks the server.
        match self.js.get_stream(name).await {
            Ok(_) => Ok(true),
            Err(error)
                if matches!(
                    error.kind(),
                    jetstream::context::GetStreamErrorKind::JetStream(inner)
                        if inner.error_code() == jetstream::ErrorCode::STREAM_NOT_FOUND
                ) =>
            {
                Ok(false)
            }
            Err(error) => Err(BusError::Other(format!("{name}: {error}"))),
        }
    }

    /// Whether the tenant still owns a stream or bucket on the bus.
    pub async fn tenant_resources_exist(&self, tenant_id: &str) -> Result<bool> {
        validate_tenant_id(tenant_id)?;
        for name in Self::tenant_streams(tenant_id) {
            if self.stream_exists(&name).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Deletes everything the tenant has on the bus: its own streams and
    /// buckets, its events in `MINGA_EVENTS`, its leases, and the node-join
    /// records that name it in the shared status bucket. Without this a tenant
    /// created later under the same ID would inherit the old owner's audit,
    /// logs, usage and status. Safe to repeat.
    pub async fn delete_tenant_resources(&self, tenant_id: &str) -> Result<()> {
        self.delete_resources(tenant_id, None).await
    }

    fn marker_key(tenant_id: &str) -> String {
        format!("incarnation.{tenant_id}")
    }

    async fn read_marker(&self, tenant_id: &str) -> Result<crate::Marked> {
        let key = Self::marker_key(tenant_id);
        let entry = self
            .status_kv
            .entry(&key)
            .await
            .map_err(|error| BusError::Kv(format!("get {key}: {error}")))?;
        match entry {
            Some(entry) if matches!(entry.operation, KvOperation::Put) => {
                let marker = serde_json::from_slice(&entry.value)
                    .map_err(|error| BusError::Serialization(format!("{key}: {error}")))?;
                Ok(Some((marker, entry.revision)))
            }
            _ => Ok(None),
        }
    }

    /// Writes the marker if the ID is still at `revision` (`None`: still
    /// free). A lost race is [`BusError::Fenced`].
    async fn write_marker(
        &self,
        tenant_id: &str,
        generation: u64,
        deleting: bool,
        revision: Option<u64>,
    ) -> Result<u64> {
        let key = Self::marker_key(tenant_id);
        let value = Bytes::from(
            serde_json::to_vec(&crate::TenantMarker {
                generation,
                deleting,
                since_unix_ms: now_millis(),
            })
            .map_err(|error| BusError::Serialization(error.to_string()))?,
        );
        let written = match revision {
            None => self
                .status_kv
                .create(&key, value)
                .await
                .map_err(|e| e.to_string()),
            Some(revision) => self
                .status_kv
                .update(&key, value, revision)
                .await
                .map_err(|e| e.to_string()),
        };
        written.map_err(|error| {
            BusError::Fenced(format!(
                "tenant {tenant_id} changed on another manager while this step ran: {error}"
            ))
        })
    }

    /// Stops a delete whose fence was taken over or released since it began.
    async fn check_fence(&self, tenant_id: &str, fence: Option<crate::DeleteFence>) -> Result<()> {
        let Some(fence) = fence else {
            return Ok(());
        };
        match self.read_marker(tenant_id).await? {
            Some((marker, revision)) if marker.deleting && revision == fence.revision => Ok(()),
            _ => Err(BusError::Fenced(format!(
                "the delete of tenant {tenant_id} was taken over or finished by another manager"
            ))),
        }
    }

    async fn delete_resources(
        &self,
        tenant_id: &str,
        fence: Option<crate::DeleteFence>,
    ) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("delete tenant bus resources")?;
        self.check_fence(tenant_id, fence).await?;
        self.ensured_tenants.lock().unwrap().remove(tenant_id);
        self.manager_assignments_kv
            .lock()
            .unwrap()
            .remove(tenant_id);
        self.js
            .get_stream("MINGA_EVENTS")
            .await
            .map_err(|error| BusError::Other(format!("MINGA_EVENTS: {error}")))?
            .purge()
            .filter(format!("minga.{tenant_id}.>"))
            .await
            .map_err(|error| BusError::Other(format!("purge {tenant_id} events: {error}")))?;
        self.check_fence(tenant_id, fence).await?;
        let lease_prefix = format!("{tenant_id}.lease.");
        let leases = self.leases_kv.store("delete tenant leases")?;
        let mut keys = leases
            .keys()
            .await
            .map_err(|error| BusError::Kv(format!("lease keys: {error}")))?;
        while let Some(key) = keys.next().await {
            let key = key.map_err(|error| BusError::Kv(format!("lease keys: {error}")))?;
            if key.starts_with(&lease_prefix) {
                leases
                    .purge(&key)
                    .await
                    .map_err(|error| BusError::Kv(format!("purge {key}: {error}")))?;
            }
        }
        let mut keys = self
            .status_kv
            .keys()
            .await
            .map_err(|error| BusError::Kv(format!("status keys: {error}")))?;
        while let Some(key) = keys.next().await {
            let key = key.map_err(|error| BusError::Kv(format!("status keys: {error}")))?;
            if !key.starts_with(subjects::NODE_JOIN_PREFIX) {
                continue;
            }
            self.check_fence(tenant_id, fence).await?;
            // Only while the key is still the revision read: a node ID the
            // deleted tenant had may have joined another tenant since, and that
            // newer record must stay. A revision conflict re-reads it; any other
            // failure is returned, before the streams go, so the delete can be
            // repeated.
            let mut settled = false;
            for _ in 0..3 {
                let Some(entry) = self
                    .status_kv
                    .entry(&key)
                    .await
                    .map_err(|error| BusError::Kv(format!("get {key}: {error}")))?
                else {
                    settled = true;
                    break;
                };
                if entry.value.as_ref() != tenant_id.as_bytes() {
                    settled = true;
                    break;
                }
                match self
                    .status_kv
                    .purge_expect_revision(&key, Some(entry.revision))
                    .await
                {
                    Ok(()) => {
                        settled = true;
                        break;
                    }
                    Err(error)
                        if error.kind() == jetstream::kv::PurgeErrorKind::WrongLastRevision => {}
                    Err(error) => {
                        return Err(BusError::Kv(format!("purge {key}: {error}")));
                    }
                }
            }
            if !settled {
                // Still changing under us after every retry: stop before the
                // streams go, so a repeated delete tries this record again.
                return Err(BusError::Kv(format!(
                    "node-join record {key} kept changing during tenant cleanup; delete again"
                )));
            }
        }
        // Last, so that a failure above leaves a stream behind and the tenant
        // still shows as having resources: a repeated delete then finishes the
        // cleanup, and a create over the leftovers is refused.
        for name in Self::tenant_streams(tenant_id) {
            self.check_fence(tenant_id, fence).await?;
            if let Err(error) = self.js.delete_stream(&name).await {
                // Gone already, or a concurrent delete won.
                if self.stream_exists(&name).await? {
                    return Err(BusError::Other(format!("delete {name}: {error}")));
                }
            }
        }
        Ok(())
    }

    /// Gives `stream` at least as many replicas as the shared lease bucket,
    /// which `ensure_replicas` sizes to the cluster.
    ///
    /// A write here carries a full stream config read a moment earlier, so one
    /// that lands after `ensure_replicas` raised both streams further would
    /// lower this one again. Each pass re-reads both counts and repairs the
    /// stream until it is at least the lease bucket's, then stops.
    async fn match_lease_replicas(&self, stream: &str) -> Result<()> {
        for _ in 0..5 {
            if self.match_lease_replicas_once(stream).await? {
                return Ok(());
            }
        }
        tracing::warn!(stream, "replica count did not settle at the lease bucket's");
        Ok(())
    }

    /// One pass of `match_lease_replicas`; whether the stream was already
    /// at least as replicated as the lease bucket.
    async fn match_lease_replicas_once(&self, stream: &str) -> Result<bool> {
        let replicas = self
            .js
            .get_stream("KV_MINGA_LEASES")
            .await
            .map_err(|error| BusError::Other(format!("KV_MINGA_LEASES: {error}")))?
            .info()
            .await
            .map_err(|error| BusError::Other(format!("KV_MINGA_LEASES info: {error}")))?
            .config
            .num_replicas;
        let mut handle = self
            .js
            .get_stream(stream)
            .await
            .map_err(|error| BusError::Other(format!("{stream}: {error}")))?;
        let mut config = handle
            .info()
            .await
            .map_err(|error| BusError::Other(format!("{stream} info: {error}")))?
            .config
            .clone();
        if config.num_replicas >= replicas {
            return Ok(true);
        }
        config.num_replicas = replicas;
        self.js
            .update_stream(config)
            .await
            .map_err(|error| BusError::Other(format!("{stream} replicas: {error}")))?;
        Ok(false)
    }

    pub async fn configure_tenant_quota(
        &self,
        tenant_id: &str,
        quotas: &minga_state::types::TenantQuotas,
    ) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        self.ensure_tenant_resources(tenant_id).await?;
        let bytes = quotas
            .jetstream_bytes
            .map(|value| value.max(1).min(MAX_TENANT_STREAM_MAX_BYTES as u64) as i64);
        let age = quotas.jetstream_age_secs.map(|value| {
            Duration::from_secs(value.max(1).min(MAX_TENANT_STREAM_MAX_AGE.as_secs()))
        });
        let resources = [
            (
                format!("MINGA_LOGS_{tenant_id}"),
                DEFAULT_TENANT_STREAM_MAX_BYTES,
                DEFAULT_TENANT_STREAM_MAX_AGE,
                false,
            ),
            (
                format!("MINGA_AUDIT_{tenant_id}"),
                64 * 1024 * 1024,
                Duration::from_secs(365 * 24 * 3600),
                false,
            ),
            (
                format!("MINGA_USAGE_{tenant_id}"),
                DEFAULT_TENANT_STREAM_MAX_BYTES,
                DEFAULT_TENANT_STREAM_MAX_AGE,
                false,
            ),
            (
                format!("KV_MINGA_STATUS_{tenant_id}"),
                DEFAULT_TENANT_STREAM_MAX_BYTES,
                Duration::ZERO,
                true,
            ),
            (
                format!("KV_MINGA_USAGE_{tenant_id}"),
                DEFAULT_TENANT_STREAM_MAX_BYTES,
                Duration::from_secs(24 * 3600),
                true,
            ),
            (
                format!("KV_MINGA_BUDGET_{tenant_id}"),
                DEFAULT_TENANT_STREAM_MAX_BYTES,
                Duration::ZERO,
                true,
            ),
        ];
        for (name, default_bytes, default_age, kv) in resources {
            let mut stream = self
                .js
                .get_stream(&name)
                .await
                .map_err(|error| BusError::Other(format!("{name}: {error}")))?;
            let mut config = stream
                .info()
                .await
                .map_err(|error| BusError::Other(format!("{name} info: {error}")))?
                .config
                .clone();
            config.max_bytes = bytes.unwrap_or(default_bytes);
            config.max_age = age.unwrap_or(default_age);
            if kv || name.starts_with("MINGA_USAGE_") {
                config.duplicate_window = if config.max_age > Duration::ZERO {
                    config.max_age.min(Duration::from_secs(120))
                } else {
                    Duration::from_secs(120)
                };
            }
            self.js
                .update_stream(config)
                .await
                .map_err(|error| BusError::Other(format!("configure {name}: {error}")))?;
        }
        Ok(())
    }

    async fn tenant_status_store(&self, tenant_id: &str) -> Result<jetstream::kv::Store> {
        validate_tenant_id(tenant_id)?;
        if self
            .worker_tenant_id
            .as_deref()
            .is_some_and(|worker| worker != tenant_id)
        {
            return Err(BusError::Kv(
                "worker cannot access another tenant's status bucket".into(),
            ));
        }
        let bucket = format!("MINGA_STATUS_{tenant_id}");
        if self.worker_node_id.is_none() {
            self.ensure_tenant_resources(tenant_id).await?;
        }
        match self.js.get_key_value(&bucket).await {
            Ok(store) => Ok(store),
            // The cache says the bucket was set up, but another manager
            // deleted it (issue #203): forget the cache entry and set it up
            // again, which the marker allows unless the tenant is being deleted.
            Err(error)
                if self.worker_node_id.is_none()
                    && matches!(
                        error.kind(),
                        jetstream::context::KeyValueErrorKind::GetBucket
                    ) =>
            {
                self.ensured_tenants.lock().unwrap().remove(tenant_id);
                self.ensure_tenant_resources(tenant_id).await?;
                self.js
                    .get_key_value(&bucket)
                    .await
                    .map_err(|error| BusError::Kv(format!("open {bucket}: {error}")))
            }
            Err(error) => Err(BusError::Kv(format!("open {bucket}: {error}"))),
        }
    }

    /// Connect to a NATS server and set up streams/KV buckets.
    ///
    /// This is the **plaintext** constructor. It exists for localhost and
    /// development use only; production callers should use
    /// [`NatsBus::connect_secure`], which requires TLS material and refuses
    /// to downgrade.
    pub async fn connect(url: &str) -> Result<Arc<Self>> {
        Self::connect_with_ttl(url, DEFAULT_LEASE_TTL).await
    }

    /// Connect with a custom lease TTL (plaintext — see [`NatsBus::connect`]).
    pub async fn connect_with_ttl(url: &str, lease_ttl: Duration) -> Result<Arc<Self>> {
        Self::connect_inner(url, lease_ttl, None).await
    }

    /// Connect with token authentication (plaintext transport — for mTLS,
    /// see [`NatsBus::connect_secure`]). A compromised token alone must
    /// not be sufficient in production: pair with TLS.
    pub async fn connect_with_token(url: &str, token: &str) -> Result<Arc<Self>> {
        Self::connect_inner(url, DEFAULT_LEASE_TTL, Some(token)).await
    }

    /// Raises the file store cap the tenant capacity check compares against
    /// (issue #261). The manager calls this once at startup with the
    /// `--nats-max-file-store` value, so the tenant limit tracks the store
    /// cap. This changes only the check, never the server's own
    /// `max_file_store`: with the bundled sidecar the flag sets both, with
    /// external NATS the server cap is the operator's own configuration.
    pub fn set_max_file_store(&self, bytes: i64) {
        self.max_file_store
            .store(bytes, std::sync::atomic::Ordering::Relaxed);
    }

    /// The file store cap currently in effect (see [`NatsBus::set_max_file_store`]).
    pub fn max_file_store(&self) -> i64 {
        self.max_file_store
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Connect as a worker without creating streams or buckets.
    ///
    /// Plaintext worker connections are intended only for local development;
    /// production workers should use [`Self::connect_worker_secure`].
    pub async fn connect_worker(url: &str, node_id: u64, tenant_id: &str) -> Result<Arc<Self>> {
        validate_tenant_id(tenant_id)?;
        Self::connect_worker_with_token_inner(url, node_id, tenant_id, None).await
    }

    pub async fn connect_worker_with_token(
        url: &str,
        token: &str,
        node_id: u64,
        tenant_id: &str,
    ) -> Result<Arc<Self>> {
        validate_tenant_id(tenant_id)?;
        Self::connect_worker_with_token_inner(url, node_id, tenant_id, Some(token)).await
    }

    async fn connect_worker_with_token_inner(
        url: &str,
        node_id: u64,
        tenant_id: &str,
        token: Option<&str>,
    ) -> Result<Arc<Self>> {
        let mut options = worker_options(
            Self::with_connection_gauge(async_nats::ConnectOptions::new()),
            node_id,
            tenant_id,
        );
        if let Some(token) = token {
            options = options.token(token.to_string());
        }
        Self::ensure_crypto_provider();
        let client = options
            .connect(seed_list(url))
            .await
            .map_err(|error| BusError::Connection(error.to_string()))?;
        Self::from_worker_client(client, node_id, tenant_id).await
    }

    /// This workspace links rustls with both ring and aws-lc-rs enabled
    /// (via dev/test dependencies), so auto-detection is ambiguous and
    /// panics in some binaries. Pin the process default; a provider
    /// already installed by the host application always wins.
    fn ensure_crypto_provider() {
        let _ = async_nats::rustls::crypto::ring::default_provider().install_default();
    }

    /// Track the connection state in the `minga_nats_connected` gauge.
    fn with_connection_gauge(options: async_nats::ConnectOptions) -> async_nats::ConnectOptions {
        options.event_callback(|event| async move {
            match event {
                async_nats::Event::Connected => minga_telemetry::METRICS.nats_connected.set(1.0),
                async_nats::Event::Disconnected | async_nats::Event::Closed => {
                    minga_telemetry::METRICS.nats_connected.set(0.0)
                }
                _ => {}
            }
        })
    }

    async fn connect_inner(
        url: &str,
        lease_ttl: Duration,
        token: Option<&str>,
    ) -> Result<Arc<Self>> {
        Self::ensure_crypto_provider();
        let mut options = Self::with_connection_gauge(
            async_nats::ConnectOptions::new().ignore_discovered_servers(),
        );
        if let Some(token) = token {
            options = options.token(token.to_string());
        }
        let client = options
            .connect(seed_list(url))
            .await
            .map_err(|e| BusError::Connection(e.to_string()))?;
        let js = jetstream::new(client.clone());

        let (status_kv, leases_kv) = Self::setup_when_ready(&js, lease_ttl).await?;
        let api_level = Self::read_api_level(&js, &client).await;

        Ok(Arc::new(Self {
            client,
            js,
            status_kv,
            worker_assignments_kv: None,
            manager_assignments_kv: Default::default(),
            leases_kv,
            api_level,
            worker_node_id: None,
            worker_tenant_id: None,
            system_client: tokio::sync::OnceCell::new(),
            ensured_tenants: Default::default(),
            max_file_store: std::sync::atomic::AtomicI64::new(DEFAULT_MAX_FILE_STORE),
        }))
    }

    /// Connect to a NATS server over **TLS**, with client certificate
    /// authentication.
    ///
    /// The TLS material is validated before the connection is attempted, and
    /// the connection is configured with `require_tls(true)`: a server that
    /// does not offer TLS fails the handshake instead of silently accepting
    /// plaintext.
    ///
    /// `url` must use the `tls://` scheme and name the host the server
    /// certificate is expected to carry. `config.expected_server_name` is the
    /// name checked against the certificate's SANs.
    pub async fn connect_secure(
        url: &str,
        config: &crate::tls::NatsTlsConfig,
    ) -> Result<Arc<Self>> {
        let options = Self::secure_options(url, config, None)?;

        Self::ensure_crypto_provider();
        let client =
            async_nats::connect_with_options(seed_list(url), options.ignore_discovered_servers())
                .await
                .map_err(|e| BusError::Connection(format!("TLS connection failed: {e}")))?;

        let js = jetstream::new(client.clone());

        let (status_kv, leases_kv) = Self::setup_when_ready(&js, DEFAULT_LEASE_TTL).await?;
        let api_level = Self::read_api_level(&js, &client).await;

        Ok(Arc::new(Self {
            client,
            js,
            status_kv,
            worker_assignments_kv: None,
            manager_assignments_kv: Default::default(),
            leases_kv,
            api_level,
            worker_node_id: None,
            worker_tenant_id: None,
            system_client: tokio::sync::OnceCell::new(),
            ensured_tenants: Default::default(),
            max_file_store: std::sync::atomic::AtomicI64::new(DEFAULT_MAX_FILE_STORE),
        }))
    }

    /// Connect over TLS with a custom lease TTL.
    pub async fn connect_secure_with_ttl(
        url: &str,
        config: &crate::tls::NatsTlsConfig,
        lease_ttl: Duration,
    ) -> Result<Arc<Self>> {
        let options = Self::secure_options(url, config, None)?;

        Self::ensure_crypto_provider();
        let client =
            async_nats::connect_with_options(seed_list(url), options.ignore_discovered_servers())
                .await
                .map_err(|e| BusError::Connection(format!("TLS connection failed: {e}")))?;

        let js = jetstream::new(client.clone());

        let (status_kv, leases_kv) = Self::setup_when_ready(&js, lease_ttl).await?;
        let api_level = Self::read_api_level(&js, &client).await;

        Ok(Arc::new(Self {
            client,
            js,
            status_kv,
            worker_assignments_kv: None,
            manager_assignments_kv: Default::default(),
            leases_kv,
            api_level,
            worker_node_id: None,
            worker_tenant_id: None,
            system_client: tokio::sync::OnceCell::new(),
            ensured_tenants: Default::default(),
            max_file_store: std::sync::atomic::AtomicI64::new(DEFAULT_MAX_FILE_STORE),
        }))
    }

    /// Connect a worker over mTLS and open only already-created buckets.
    pub async fn connect_worker_secure(
        url: &str,
        config: &crate::tls::NatsTlsConfig,
        node_id: u64,
        tenant_id: &str,
    ) -> Result<Arc<Self>> {
        validate_tenant_id(tenant_id)?;
        let options = Self::secure_options(url, config, None)?;
        Self::ensure_crypto_provider();
        let client = async_nats::connect_with_options(
            seed_list(url),
            worker_options(options, node_id, tenant_id),
        )
        .await
        .map_err(|error| BusError::Connection(format!("TLS connection failed: {error}")))?;
        Self::from_worker_client(client, node_id, tenant_id).await
    }

    pub async fn connect_worker_secure_with_credentials(
        url: &str,
        config: &crate::tls::NatsTlsConfig,
        credentials: &str,
        node_id: u64,
        tenant_id: &str,
    ) -> Result<Arc<Self>> {
        validate_tenant_id(tenant_id)?;
        let options = Self::secure_options(url, config, Some(credentials))?;
        Self::ensure_crypto_provider();
        let client = async_nats::connect_with_options(
            seed_list(url),
            worker_options(options, node_id, tenant_id),
        )
        .await
        .map_err(|error| BusError::Connection(format!("TLS connection failed: {error}")))?;
        Self::from_worker_client(client, node_id, tenant_id).await
    }

    /// Connect a manager with NATS JWT credentials over mTLS.
    pub async fn connect_secure_with_credentials(
        url: &str,
        config: &crate::tls::NatsTlsConfig,
        credentials: &str,
    ) -> Result<Arc<Self>> {
        let options = Self::secure_options(url, config, Some(credentials))?;
        Self::ensure_crypto_provider();
        let client =
            async_nats::connect_with_options(seed_list(url), options.ignore_discovered_servers())
                .await
                .map_err(|error| BusError::Connection(format!("TLS connection failed: {error}")))?;
        let js = jetstream::new(client.clone());
        let (status_kv, leases_kv) = Self::setup_when_ready(&js, DEFAULT_LEASE_TTL).await?;
        let api_level = Self::read_api_level(&js, &client).await;
        Ok(Arc::new(Self {
            client,
            js,
            status_kv,
            worker_assignments_kv: None,
            manager_assignments_kv: Default::default(),
            leases_kv,
            api_level,
            worker_node_id: None,
            worker_tenant_id: None,
            system_client: tokio::sync::OnceCell::new(),
            ensured_tenants: Default::default(),
            max_file_store: std::sync::atomic::AtomicI64::new(DEFAULT_MAX_FILE_STORE),
        }))
    }

    fn secure_options(
        url: &str,
        config: &crate::tls::NatsTlsConfig,
        credentials: Option<&str>,
    ) -> Result<async_nats::ConnectOptions> {
        config
            .preflight()
            .map_err(|error| BusError::Connection(format!("TLS preflight failed: {error}")))?;
        config
            .validate_url(url)
            .map_err(|error| BusError::Connection(format!("TLS URL rejected: {error}")))?;
        let options = match credentials {
            Some(credentials) => config.connect_options_with_credentials(credentials),
            None => config.connect_options(),
        };
        options
            .map(Self::with_connection_gauge)
            .map_err(|error| BusError::Connection(format!("TLS configuration failed: {error}")))
    }

    async fn from_worker_client(
        client: Client,
        node_id: u64,
        tenant_id: &str,
    ) -> Result<Arc<Self>> {
        validate_tenant_id(tenant_id)?;
        let js = jetstream::new(client.clone());
        let status_bucket = format!("MINGA_STATUS_{tenant_id}");
        let status_kv = js
            .get_key_value(&status_bucket)
            .await
            .map_err(|error| BusError::Kv(format!("open {status_bucket}: {error}")))?;
        let assignments_kv = SharedKv::worker(&js, &subjects::assignment_bucket(tenant_id)).await?;
        let leases_kv = SharedKv::worker(&js, "MINGA_LEASES").await?;
        Ok(Arc::new(Self {
            client,
            js,
            status_kv,
            worker_assignments_kv: Some(assignments_kv),
            manager_assignments_kv: Default::default(),
            leases_kv,
            api_level: None,
            worker_node_id: Some(node_id),
            worker_tenant_id: Some(tenant_id.to_owned()),
            system_client: tokio::sync::OnceCell::new(),
            ensured_tenants: Default::default(),
            max_file_store: std::sync::atomic::AtomicI64::new(DEFAULT_MAX_FILE_STORE),
        }))
    }

    /// Creates streams and KV buckets, waiting for JetStream to be ready.
    ///
    /// A freshly started `nats-server` accepts TCP connections before its
    /// JetStream storage is initialized; creating streams or KV buckets in
    /// that window fails with internal errors (`meta.inf.tmp: no such file
    /// or directory`). Retry for a bounded period instead of failing the
    /// whole node startup on a lost race.
    async fn setup_when_ready(
        js: &JetStream,
        lease_ttl: Duration,
    ) -> Result<(jetstream::kv::Store, SharedKv)> {
        const MAX_ATTEMPTS: u32 = 20;
        for attempt in 1..=MAX_ATTEMPTS {
            match Self::setup_all(js, lease_ttl).await {
                Ok(stores) => return Ok(stores),
                Err(error) if attempt < MAX_ATTEMPTS => {
                    tracing::debug!(attempt, error = %error, "JetStream not ready yet; retrying");
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(error) => return Err(error),
            }
        }
        unreachable!("loop returns on success or final failure")
    }
    async fn setup_all(
        js: &JetStream,
        lease_ttl: Duration,
    ) -> Result<(jetstream::kv::Store, SharedKv)> {
        Self::setup_streams(js).await?;
        let status_kv = Self::setup_kv(js, "MINGA_STATUS", Duration::ZERO).await?;
        let leases_kv = Self::setup_kv(js, "MINGA_LEASES", lease_ttl).await?;
        // Leases expire on their own; the status bucket keeps keys forever.
        purge_legacy_keys(&status_kv).await;
        Ok((status_kv, SharedKv::Manager(leases_kv)))
    }

    async fn setup_streams(js: &JetStream) -> Result<()> {
        // 1.2.0 streams on `minga.log.>` and `minga.ctl.node.>` overlap
        // `minga.*.node.>`, so both leave the namespace before MINGA_EVENTS
        // moves; otherwise that update fails with error 10065 (#204).
        //
        // Tenant logs use `minga.<tenant>.log.>`; the legacy stream below
        // stays outside the tenant namespace so these filters cannot overlap.
        let logs = StreamConfig {
            name: "MINGA_LOGS".to_string(),
            subjects: vec!["legacy.minga.log.>".to_string()],
            retention: RetentionPolicy::Limits,
            max_bytes: MINGA_LOGS_MAX_BYTES,
            max_age: Duration::from_secs(24 * 3600),
            ..Default::default()
        };
        let mut stream = js
            .get_or_create_stream(logs)
            .await
            .map_err(|error| BusError::Other(format!("MINGA_LOGS: {error}")))?;
        let mut config = stream
            .info()
            .await
            .map_err(|error| BusError::Other(format!("MINGA_LOGS info: {error}")))?
            .config
            .clone();
        if config.subjects != ["legacy.minga.log.>"] {
            config.subjects = vec!["legacy.minga.log.>".to_string()];
            js.update_stream(config)
                .await
                .map_err(|error| BusError::Other(format!("MINGA_LOGS subjects: {error}")))?;
        }

        // 1.2.0's node command stream; nothing reads it since 1.3.0. It is
        // moved, not created or deleted, so an upgraded store keeps its data.
        match js.get_stream("MINGA_COMMANDS").await {
            Ok(mut stream) => {
                let mut config = stream
                    .info()
                    .await
                    .map_err(|error| BusError::Other(format!("MINGA_COMMANDS info: {error}")))?
                    .config
                    .clone();
                if config.subjects != ["legacy.minga.ctl.node.>"] {
                    config.subjects = vec!["legacy.minga.ctl.node.>".to_string()];
                    js.update_stream(config).await.map_err(|error| {
                        BusError::Other(format!("MINGA_COMMANDS subjects: {error}"))
                    })?;
                }
            }
            Err(error)
                if matches!(
                    error.kind(),
                    jetstream::context::GetStreamErrorKind::JetStream(ref inner)
                        if inner.error_code() == jetstream::ErrorCode::STREAM_NOT_FOUND
                ) => {}
            Err(error) => return Err(BusError::Other(format!("MINGA_COMMANDS: {error}"))),
        }

        // MINGA_EVENTS — status reports and lifecycle events. Capped in bytes
        // (issue #261): without a max_bytes it grew until the file store
        // filled, and the store is shared with every tenant's streams.
        let event_subjects = EVENT_SUBJECTS.map(str::to_string).to_vec();
        let events = StreamConfig {
            name: "MINGA_EVENTS".to_string(),
            subjects: event_subjects.clone(),
            retention: RetentionPolicy::Limits,
            max_bytes: MINGA_EVENTS_MAX_BYTES,
            max_age: Duration::from_secs(72 * 3600),
            ..Default::default()
        };
        let mut stream = js
            .get_or_create_stream(events)
            .await
            .map_err(|e| BusError::Other(format!("MINGA_EVENTS: {e}")))?;
        // A stream created before tenant-first subjects keeps its old filter;
        // without this update every tenant publish fails with "no stream found".
        // A stream created before the byte cap keeps no cap; both are fixed here.
        let mut config = stream
            .info()
            .await
            .map_err(|e| BusError::Other(format!("MINGA_EVENTS info: {e}")))?
            .config
            .clone();
        if config.subjects != event_subjects || config.max_bytes != MINGA_EVENTS_MAX_BYTES {
            config.subjects = event_subjects;
            config.max_bytes = MINGA_EVENTS_MAX_BYTES;
            js.update_stream(config)
                .await
                .map_err(|e| BusError::Other(format!("MINGA_EVENTS subjects: {e}")))?;
        }

        Ok(())
    }

    async fn setup_kv(
        js: &JetStream,
        bucket: &str,
        max_age: Duration,
    ) -> Result<jetstream::kv::Store> {
        Self::setup_kv_with_cap(js, bucket, max_age, BUCKET_MAX_CONSUMERS).await
    }

    async fn setup_kv_with_cap(
        js: &JetStream,
        bucket: &str,
        max_age: Duration,
        max_consumers: i32,
    ) -> Result<jetstream::kv::Store> {
        // Get before create: an update would reset replicas raised by
        // `ensure_replicas` back to one.
        if let Ok(mut store) = js.get_key_value(bucket).await {
            if max_age > Duration::ZERO {
                let mut config = store
                    .stream
                    .info()
                    .await
                    .map_err(|e| BusError::Kv(format!("{bucket} info: {e}")))?
                    .config
                    .clone();
                if config.max_age != max_age {
                    config.max_age = max_age;
                    // The server refuses a duplicate window longer than max
                    // age, so a shorter TTL must shrink it too. Same sizing
                    // as async-nats uses when it creates the bucket.
                    config.duplicate_window = max_age.min(Duration::from_secs(120));
                    js.update_stream(config)
                        .await
                        .map_err(|e| BusError::Kv(format!("{bucket} max age: {e}")))?;
                }
            }
            Self::lift_consumer_cap(js, bucket, &mut store, max_consumers).await?;
            return Ok(store);
        }
        let config = KvConfig {
            bucket: bucket.to_string(),
            history: 1,
            max_age,
            ..Default::default()
        };
        let mut store = js
            .create_key_value(config)
            .await
            .map_err(|e| BusError::Kv(format!("{bucket}: {e}")))?;
        Self::lift_consumer_cap(js, bucket, &mut store, max_consumers).await?;
        Ok(store)
    }

    /// nats-server 2.15 caps a stream at 1,000 consumers unless the stream
    /// sets a positive `max_consumers` (-1 means "server default" there).
    /// Every worker holds two watches on the assignment bucket, so the cap
    /// would block new workers at about 500.
    async fn lift_consumer_cap(
        js: &JetStream,
        bucket: &str,
        store: &mut jetstream::kv::Store,
        max_consumers: i32,
    ) -> Result<()> {
        let mut config = store
            .stream
            .info()
            .await
            .map_err(|e| BusError::Kv(format!("{bucket} info: {e}")))?
            .config
            .clone();
        if config.max_consumers >= max_consumers {
            return Ok(());
        }
        config.max_consumers = max_consumers;
        if let Err(error) = js.update_stream(config).await {
            // Servers before 2.12.5 refuse to change max_consumers after
            // creation, but they also have no default cap to lift.
            tracing::warn!(
                bucket,
                %error,
                "cannot raise the bucket's consumer limit; fine on servers older than 2.15"
            );
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// EventBus implementation
// ---------------------------------------------------------------------------

#[async_trait]
impl EventBus for NatsBus {
    async fn publish_event(&self, subject: &str, payload: &[u8]) -> Result<()> {
        self.require_manager("publish events")?;
        let _timer = minga_telemetry::METRICS
            .bus_publish_latency_seconds
            .with_label_values(&["events"])
            .start_timer();
        self.js
            .publish(subject.to_string(), Bytes::copy_from_slice(payload))
            .await
            .map_err(|e| BusError::Publish(e.to_string()))?
            .await
            .map_err(|e| BusError::Publish(format!("ack: {e}")))?;
        Ok(())
    }

    async fn publish_usage(&self, event: &UsageEvent) -> Result<()> {
        validate_tenant_id(&event.tenant_id)?;
        if event.service_id.is_empty()
            || event.request_id.is_empty()
            || event
                .request_id
                .bytes()
                .any(|byte| matches!(byte, b'\r' | b'\n'))
        {
            return Err(BusError::Publish(
                "invalid usage service or request ID".into(),
            ));
        }
        match self.worker_tenant_id.as_deref() {
            Some(worker_tenant) if worker_tenant == event.tenant_id => {}
            Some(_) => {
                return Err(BusError::Publish(
                    "worker cannot publish usage for another tenant".into(),
                ));
            }
            None => self.ensure_tenant_resources(&event.tenant_id).await?,
        }
        let subject = crate::usage_subject(&event.tenant_id, &event.service_id)?;
        let payload = serde_json::to_vec(event)
            .map_err(|error| BusError::Serialization(error.to_string()))?;
        let mut headers = HeaderMap::new();
        headers.insert("Nats-Msg-Id", event.request_id.as_str());
        let ack = self
            .js
            .publish_with_headers(subject, headers, Bytes::from(payload))
            .await
            .map_err(|error| BusError::Publish(error.to_string()))?
            .await
            .map_err(|error| BusError::Publish(format!("usage ack: {error}")))?;
        if !ack.duplicate {
            minga_telemetry::METRICS.record_agent_usage(
                &event.tenant_id,
                event.input_tokens,
                event.output_tokens,
                event.cost_micros.unwrap_or_default(),
            );
        }
        Ok(())
    }

    async fn usage_events(
        &self,
        tenant_id: &str,
        since_unix_ms: u64,
        customer: Option<&str>,
        limit: usize,
    ) -> Result<Vec<UsageEvent>> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("query usage")?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut events = VecDeque::new();
        visit_usage(&self.js, tenant_id, since_unix_ms, |event| {
            if customer.is_none_or(|customer| event.customer_id == customer) {
                events.push_back(event);
                if events.len() > limit {
                    events.pop_front();
                }
            }
        })
        .await?;
        Ok(events.into())
    }

    async fn usage_totals(&self, since_unix_ms: u64) -> Result<Vec<(String, UsageTotals)>> {
        self.require_manager("aggregate usage")?;
        use futures::TryStreamExt;

        let mut streams = self.js.streams();
        let mut totals = Vec::new();
        while let Some(info) = streams
            .try_next()
            .await
            .map_err(|error| BusError::Subscribe(format!("list streams: {error}")))?
        {
            let Some(tenant_id) = info.config.name.strip_prefix("MINGA_USAGE_") else {
                continue;
            };
            if validate_tenant_id(tenant_id).is_err() {
                continue;
            }
            let mut total = UsageTotals::default();
            visit_usage(&self.js, tenant_id, since_unix_ms, |event| {
                total.request_count = total.request_count.saturating_add(1);
                total.input_tokens = total.input_tokens.saturating_add(event.input_tokens);
                total.output_tokens = total.output_tokens.saturating_add(event.output_tokens);
                total.cost_micros = total
                    .cost_micros
                    .saturating_add(event.cost_micros.unwrap_or_default());
            })
            .await?;
            totals.push((tenant_id.to_owned(), total));
        }
        Ok(totals)
    }
    async fn subscribe_events(&self, patterns: &[&str]) -> Result<EventStream> {
        self.require_manager("subscribe to events")?;
        let stream = self
            .js
            .get_stream("MINGA_EVENTS")
            .await
            .map_err(|e| BusError::Subscribe(format!("get stream: {e}")))?;

        let filter_subjects: Vec<String> = patterns.iter().map(|s| s.to_string()).collect();
        // Pull consumers need no delivery subject, unlike push consumers.
        let config = bounded(PullConsumerConfig {
            filter_subjects,
            ..Default::default()
        });

        let consumer = stream
            .create_consumer(config)
            .await
            .map_err(|e| BusError::Subscribe(format!("create consumer: {e}")))?;

        let messages = consumer
            .messages()
            .await
            .map_err(|e| BusError::Subscribe(format!("messages: {e}")))?;

        let event_stream = messages.filter_map(|msg| async move {
            match msg {
                Ok(m) => {
                    if let Err(e) = m.ack().await {
                        tracing::warn!(error = %e, subject = %m.subject, "event ack failed; JetStream will redeliver");
                    }
                    Some(BusEvent {
                        subject: m.subject.to_string(),
                        payload: m.payload.to_vec(),
                        timestamp: now_millis(),
                    })
                }
                Err(e) => {
                    tracing::warn!(error = %e, "event stream error");
                    None
                }
            }
        });

        Ok(Box::pin(event_stream))
    }

    async fn append_audit(&self, record: crate::AuditRecord) -> Result<()> {
        let tenant_id = record.tenant_id.as_str();
        validate_tenant_id(tenant_id)?;
        self.require_manager("append audit records")?;
        self.ensure_tenant_resources(tenant_id).await?;
        let payload = bincode::serde::encode_to_vec(&record, bincode::config::standard())
            .map_err(|error| BusError::Serialization(error.to_string()))?;
        self.js
            .publish(format!("minga.{tenant_id}.audit"), Bytes::from(payload))
            .await
            .map_err(|error| BusError::Publish(error.to_string()))?
            .await
            .map_err(|error| BusError::Publish(format!("audit ack: {error}")))?;
        Ok(())
    }

    async fn list_audit(&self, tenant_id: &str, limit: usize) -> Result<Vec<crate::AuditRecord>> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("list tenant audit records")?;
        self.ensure_tenant_resources(tenant_id).await?;
        let stream = self
            .js
            .get_stream(format!("MINGA_AUDIT_{tenant_id}"))
            .await
            .map_err(|error| BusError::Subscribe(format!("audit stream: {error}")))?;
        let mut consumer = stream
            .create_consumer(PullConsumerConfig {
                filter_subjects: vec![format!("minga.{tenant_id}.audit")],
                ack_policy: AckPolicy::None,
                deliver_policy: DeliverPolicy::All,
                ..Default::default()
            })
            .await
            .map_err(|error| BusError::Subscribe(format!("audit consumer: {error}")))?;
        let mut remaining = consumer
            .info()
            .await
            .map_err(|error| BusError::Subscribe(format!("audit info: {error}")))?
            .num_pending as usize;
        let mut records = VecDeque::new();
        while remaining > 0 {
            let mut batch = consumer
                .fetch()
                .max_messages(remaining.min(200))
                .expires(Duration::from_secs(5))
                .messages()
                .await
                .map_err(|error| BusError::Subscribe(format!("audit fetch: {error}")))?;
            let mut received = 0usize;
            while let Some(message) = batch.next().await {
                let message = message
                    .map_err(|error| BusError::Subscribe(format!("audit message: {error}")))?;
                received += 1;
                let (record, _) = bincode::serde::decode_from_slice::<crate::AuditRecord, _>(
                    &message.payload,
                    bincode::config::standard(),
                )
                .map_err(|error| BusError::Serialization(error.to_string()))?;
                if record.tenant_id != tenant_id {
                    return Err(BusError::Kv(
                        "audit record tenant does not match its stream".into(),
                    ));
                }
                records.push_back(record);
                if limit > 0 {
                    while records.len() > limit {
                        records.pop_front();
                    }
                }
            }
            if received == 0 {
                break;
            }
            remaining = remaining.saturating_sub(received);
        }
        Ok(records.into_iter().collect())
    }
    async fn publish_tenant_event(
        &self,
        tenant_id: &str,
        subject: &str,
        payload: &[u8],
    ) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("publish events")?;
        if !subject.starts_with(&format!("minga.{tenant_id}.task.")) {
            return Err(BusError::Publish(
                "event subject is outside tenant namespace".into(),
            ));
        }
        self.js
            .publish(subject.to_owned(), Bytes::copy_from_slice(payload))
            .await
            .map_err(|error| BusError::Publish(format!("MINGA_EVENTS: {error}")))?
            .await
            .map_err(|error| BusError::Publish(format!("MINGA_EVENTS ack: {error}")))?;
        Ok(())
    }

    async fn subscribe_tenant_events(&self, tenant_id: &str) -> Result<EventStream> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("subscribe to tenant events")?;
        let stream = self
            .js
            .get_stream("MINGA_EVENTS")
            .await
            .map_err(|error| BusError::Subscribe(format!("get MINGA_EVENTS: {error}")))?;
        let consumer = stream
            .create_consumer(bounded(PullConsumerConfig {
                filter_subjects: vec![subjects::tenant_event_wildcard(tenant_id)],
                deliver_policy: DeliverPolicy::New,
                ..Default::default()
            }))
            .await
            .map_err(|error| BusError::Subscribe(format!("tenant event consumer: {error}")))?;
        let messages = consumer
            .messages()
            .await
            .map_err(|error| BusError::Subscribe(format!("tenant event messages: {error}")))?;
        Ok(Box::pin(messages.filter_map(|message| async move {
            match message {
                Ok(message) => {
                    if let Err(error) = message.ack().await {
                        tracing::warn!(error = %error, "tenant event ack failed");
                    }
                    Some(BusEvent {
                        subject: message.subject.to_string(),
                        payload: message.payload.to_vec(),
                        timestamp: now_millis(),
                    })
                }
                Err(error) => {
                    tracing::warn!(error = %error, "tenant event stream error");
                    None
                }
            }
        })))
    }
    async fn tenant_event_history(&self, tenant_id: &str, limit: usize) -> Result<Vec<BusEvent>> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("read retained tenant events")?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let stream = self
            .js
            .get_stream("MINGA_EVENTS")
            .await
            .map_err(|error| BusError::Subscribe(format!("get MINGA_EVENTS: {error}")))?;
        let filter = subjects::tenant_event_wildcard(tenant_id);
        // Start at the tenant's `limit`-th newest event, so a call reads about
        // `limit` messages instead of the tenant's whole retention.
        let start = tenant_tail_start(&stream, &filter, limit as u64).await?;
        let mut consumer = stream
            .create_consumer(PullConsumerConfig {
                filter_subjects: vec![filter],
                ack_policy: AckPolicy::None,
                deliver_policy: DeliverPolicy::ByStartSequence {
                    start_sequence: start,
                },
                ..Default::default()
            })
            .await
            .map_err(|error| {
                BusError::Subscribe(format!("tenant event history consumer: {error}"))
            })?;
        // `start` holds the newest `limit` events of the stream as it was when
        // read, so the first `limit` from it are exactly those; events that
        // arrive meanwhile come after them and are not read.
        let mut remaining = (consumer
            .info()
            .await
            .map_err(|error| BusError::Subscribe(format!("tenant event history info: {error}")))?
            .num_pending as usize)
            .min(limit);
        let mut events = VecDeque::new();
        while remaining > 0 {
            let mut batch = consumer
                .fetch()
                .max_messages(remaining.min(200))
                .expires(Duration::from_secs(5))
                .messages()
                .await
                .map_err(|error| {
                    BusError::Subscribe(format!("tenant event history fetch: {error}"))
                })?;
            let mut received = 0usize;
            while let Some(message) = batch.next().await {
                let message = message.map_err(|error| {
                    BusError::Subscribe(format!("tenant event history message: {error}"))
                })?;
                received += 1;
                if !message
                    .subject
                    .starts_with(&format!("minga.{tenant_id}.task."))
                {
                    return Err(BusError::Subscribe(
                        "tenant event subject does not match its filter".into(),
                    ));
                }
                // The publish time, not the read time.
                let timestamp = message
                    .info()
                    .map(|info| (info.published.unix_timestamp_nanos() / 1_000_000) as u64)
                    .map_err(|error| {
                        BusError::Subscribe(format!("tenant event history metadata: {error}"))
                    })?;
                events.push_back(BusEvent {
                    subject: message.subject.to_string(),
                    payload: message.payload.to_vec(),
                    timestamp,
                });
                while events.len() > limit {
                    events.pop_front();
                }
            }
            if received == 0 {
                break;
            }
            remaining = remaining.saturating_sub(received);
        }
        Ok(events.into_iter().collect())
    }
    async fn configure_tenant_quota(
        &self,
        tenant_id: &str,
        quotas: &minga_state::types::TenantQuotas,
    ) -> Result<()> {
        NatsBus::configure_tenant_quota(self, tenant_id, quotas).await
    }

    async fn tenant_resources_exist(&self, tenant_id: &str) -> Result<bool> {
        NatsBus::tenant_resources_exist(self, tenant_id).await
    }

    async fn delete_tenant_resources(&self, tenant_id: &str) -> Result<()> {
        NatsBus::delete_tenant_resources(self, tenant_id).await
    }

    async fn check_tenant_capacity(&self, tenant_id: &str) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("check the JetStream store capacity")?;
        let store = self.max_file_store();
        // One log stream per tenant on the bus: counting them counts the
        // tenants whose reservations already sit in the store.
        let mut names = self.js.stream_names();
        let mut tenants: i64 = 0;
        while let Some(name) = names.next().await {
            let name = name.map_err(|error| BusError::Other(format!("list streams: {error}")))?;
            if name.starts_with(TENANT_LOG_STREAM_PREFIX) {
                tenants += 1;
            }
        }
        let reserved = SHARED_STREAM_RESERVATION + tenants * TENANT_STREAM_RESERVATION;
        let with_tenant = reserved + TENANT_STREAM_RESERVATION;
        if with_tenant > store {
            return Err(BusError::Capacity(format!(
                "tenant {tenant_id} would raise reserved JetStream storage to {with_tenant} \
                 bytes against the {store} byte file store cap; raise --nats-max-file-store"
            )));
        }
        Ok(())
    }

    fn set_max_file_store(&self, bytes: i64) {
        NatsBus::set_max_file_store(self, bytes);
    }

    async fn claim_tenant(&self, tenant_id: &str, generation: u64) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("claim a tenant")?;
        let marker = self.read_marker(tenant_id).await?;
        if crate::plan_claim(tenant_id, &marker, generation)? {
            self.write_marker(tenant_id, generation, false, None)
                .await?;
        }
        Ok(())
    }

    async fn begin_tenant_delete(
        &self,
        tenant_id: &str,
        generation: Option<u64>,
    ) -> Result<Option<crate::DeleteFence>> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("delete a tenant")?;
        let marker = self.read_marker(tenant_id).await?;
        let exists = marker.is_none() && self.tenant_resources_exist(tenant_id).await?;
        let Some((generation, revision)) =
            crate::plan_delete(tenant_id, &marker, generation, exists, now_millis())?
        else {
            return Ok(None);
        };
        let revision = self
            .write_marker(tenant_id, generation, true, revision)
            .await?;
        Ok(Some(crate::DeleteFence {
            generation,
            revision,
        }))
    }

    async fn abort_tenant_delete(&self, tenant_id: &str, fence: crate::DeleteFence) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("abort a tenant delete")?;
        // Compare-and-set on the fence revision: only the current holder writes.
        self.write_marker(tenant_id, fence.generation, false, Some(fence.revision))
            .await
            .map(drop)
    }

    async fn delete_tenant_incarnation(
        &self,
        tenant_id: &str,
        fence: crate::DeleteFence,
    ) -> Result<()> {
        self.delete_resources(tenant_id, Some(fence)).await?;
        self.check_fence(tenant_id, Some(fence)).await?;
        let key = Self::marker_key(tenant_id);
        self.status_kv
            .purge_expect_revision(&key, Some(fence.revision))
            .await
            .map_err(|error| BusError::Fenced(format!("release {key}: {error}")))
    }

    async fn put_assignment(&self, key: &str, value: &[u8]) -> Result<()> {
        self.require_manager("write assignments")?;
        self.assign_kv(Self::assignment_tenant(key)?)
            .await?
            .store("write assignments")?
            .put(key.to_string(), Bytes::copy_from_slice(value))
            .await
            .map_err(|error| BusError::Kv(format!("put assignment {key}: {error}")))?;
        Ok(())
    }

    async fn get_assignment(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.check_worker_key(key)?;
        self.assign_kv(Self::assignment_tenant(key)?)
            .await?
            .get(key)
            .await
            .map(|value| value.map(|bytes| bytes.to_vec()))
            .map_err(|error| BusError::Kv(format!("get assignment {key}: {error}")))
    }

    async fn list_assignments(&self, prefix: &str) -> Result<Vec<(String, Vec<u8>)>> {
        self.check_worker_prefix(prefix)?;
        if prefix.is_empty() {
            // Only a manager gets here: a worker's prefix is always its own.
            let mut all = Vec::new();
            // The only caller is the scheduler's sweep of stale keys. A tenant
            // whose bucket cannot be listed (a full consumer limit, say) is
            // skipped and logged, so it cannot stop the sweep of the others,
            // and its keys are left alone: they are not in the result, so no
            // caller can mistake them for absent and delete them.
            for tenant in self.assignment_tenants().await? {
                match self.list_tenant_assignments(&tenant, "").await {
                    Ok(entries) => all.extend(entries),
                    Err(error) => tracing::warn!(
                        %tenant,
                        %error,
                        "cannot list a tenant's assignments; leaving its stale keys for a later pass"
                    ),
                }
            }
            return Ok(all);
        }
        self.list_tenant_assignments(Self::assignment_tenant(prefix)?, prefix)
            .await
    }

    async fn delete_assignment(&self, key: &str) -> Result<()> {
        self.require_manager("delete assignments")?;
        self.assign_kv(Self::assignment_tenant(key)?)
            .await?
            .store("delete assignments")?
            .delete(key.to_string())
            .await
            .map_err(|error| BusError::Kv(format!("delete assignment {key}: {error}")))
    }

    async fn watch_assignments(&self, prefix: &str) -> Result<KvStream> {
        self.check_worker_watch(prefix)?;
        let kv = self.assign_kv(Self::assignment_tenant(prefix)?).await?;
        let (_, messages) = self
            .assignment_consumer(&kv, prefix, DeliverPolicy::All)
            .await?;
        let prefix_subject = kv.prefix().to_owned();
        let prefix = prefix.to_string();
        let stream = messages.filter_map(move |message| {
            let prefix_subject = prefix_subject.clone();
            let prefix = prefix.clone();
            async move {
                match message {
                    Ok(message) => kv_event(&prefix_subject, &message)
                        .filter(|event| crate::assignment_prefix_matches(&prefix, &event.key)),
                    Err(error) => {
                        tracing::warn!(error = %error, "assignment watch error");
                        None
                    }
                }
            }
        });
        Ok(Box::pin(stream))
    }
    async fn put_status(&self, key: &str, value: &[u8]) -> Result<()> {
        if self.worker_node_id.is_some() {
            return Err(BusError::Kv(
                "workers must write tenant-scoped status".into(),
            ));
        }
        self.status_kv
            .put(key.to_string(), Bytes::copy_from_slice(value))
            .await
            .map_err(|error| BusError::Kv(format!("put {key}: {error}")))?;
        Ok(())
    }

    async fn get_status(&self, key: &str) -> Result<Option<Vec<u8>>> {
        self.require_manager("get status")?;
        Ok(self
            .status_kv
            .get(key.to_string())
            .await
            .map_err(|error| BusError::Kv(format!("get {key}: {error}")))?
            .map(|bytes| bytes.to_vec()))
    }

    async fn list_status(&self) -> Result<Vec<(String, Vec<u8>)>> {
        self.require_manager("list statuses")?;
        use futures::StreamExt;

        let mut keys = self
            .status_kv
            .keys()
            .await
            .map_err(|e| BusError::Kv(format!("keys: {e}")))?;

        let mut entries = Vec::new();
        while let Some(key) = keys.next().await {
            let key = key.map_err(|e| BusError::Kv(format!("keys: {e}")))?;
            if let Some(bytes) = self
                .status_kv
                .get(key.clone())
                .await
                .map_err(|e| BusError::Kv(format!("get {key}: {e}")))?
            {
                entries.push((key, bytes.to_vec()));
            }
        }

        Ok(entries)
    }

    async fn watch_status(&self) -> Result<KvStream> {
        self.require_manager("watch statuses")?;
        // `watch_all()` uses DeliverPolicy::New — it only yields *future*
        // writes and never replays the current bucket contents. A status
        // watcher must see existing task statuses too, so start from the
        // beginning of the bucket history (history=1, so this is one entry
        // per key) and continue streaming updates.
        let watcher = self
            .status_kv
            .watch_all_from_revision(1)
            .await
            .map_err(|e| BusError::Kv(format!("watch: {e}")))?;

        let kv_stream = watcher.filter_map(|entry_result| async move {
            match entry_result {
                Ok(entry) => {
                    let op = match entry.operation {
                        KvOperation::Put => KvOp::Put,
                        KvOperation::Delete | KvOperation::Purge => KvOp::Delete,
                    };
                    let value = if entry.operation == KvOperation::Put {
                        Some(entry.value.to_vec())
                    } else {
                        None
                    };
                    Some(KvEvent {
                        key: entry.key,
                        value,
                        op,
                    })
                }
                Err(e) => {
                    tracing::warn!(error = %e, "kv watch error");
                    None
                }
            }
        });

        Ok(Box::pin(kv_stream))
    }
    async fn put_tenant_status(&self, tenant_id: &str, key: &str, value: &[u8]) -> Result<()> {
        if let (Some(node_id), Some(worker_tenant)) =
            (self.worker_node_id, self.worker_tenant_id.as_deref())
        {
            if tenant_id != worker_tenant || !key.starts_with(&format!("node.{node_id}.task.")) {
                return Err(BusError::Kv(format!(
                    "worker {worker_tenant}/{node_id} cannot write status key {tenant_id}/{key}"
                )));
            }
        }
        self.tenant_status_store(tenant_id)
            .await?
            .put(key.to_owned(), Bytes::copy_from_slice(value))
            .await
            .map_err(|error| BusError::Kv(format!("put {tenant_id}/{key}: {error}")))?;
        Ok(())
    }

    async fn get_tenant_status(&self, tenant_id: &str, key: &str) -> Result<Option<Vec<u8>>> {
        if let (Some(node_id), Some(worker_tenant)) =
            (self.worker_node_id, self.worker_tenant_id.as_deref())
        {
            if tenant_id != worker_tenant || !key.starts_with(&format!("node.{node_id}.task.")) {
                return Err(BusError::Kv(format!(
                    "worker {worker_tenant}/{node_id} cannot read status key {tenant_id}/{key}"
                )));
            }
        }
        Ok(self
            .tenant_status_store(tenant_id)
            .await?
            .get(key.to_owned())
            .await
            .map_err(|error| BusError::Kv(format!("get {tenant_id}/{key}: {error}")))?
            .map(|value| value.to_vec()))
    }

    async fn list_tenant_status(&self, tenant_id: &str) -> Result<Vec<(String, Vec<u8>)>> {
        self.require_manager("list tenant statuses")?;
        let store = self.tenant_status_store(tenant_id).await?;
        let mut keys = store
            .keys()
            .await
            .map_err(|error| BusError::Kv(format!("list {tenant_id} statuses: {error}")))?;
        let mut entries = Vec::new();
        while let Some(key) = keys.next().await {
            let key =
                key.map_err(|error| BusError::Kv(format!("list {tenant_id} status key: {error}")))?;
            if let Some(value) = store
                .get(key.clone())
                .await
                .map_err(|error| BusError::Kv(format!("get {tenant_id}/{key}: {error}")))?
            {
                entries.push((key, value.to_vec()));
            }
        }
        Ok(entries)
    }

    async fn list_all_tenant_status(
        &self,
        tenant_ids: &[String],
    ) -> Result<Vec<(String, String, Vec<u8>)>> {
        self.require_manager("list all tenant statuses")?;
        let mut entries = Vec::new();
        for tenant_id in tenant_ids {
            for (key, value) in self.list_tenant_status(tenant_id).await? {
                entries.push((tenant_id.clone(), key, value));
            }
        }
        Ok(entries)
    }

    async fn refresh_lease(&self, node_id: u64, registration: &[u8]) -> Result<()> {
        self.refresh_tenant_lease(minga_state::types::DEFAULT_TENANT_ID, node_id, registration)
            .await
    }

    async fn refresh_tenant_lease(
        &self,
        tenant_id: &str,
        node_id: u64,
        registration: &[u8],
    ) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        if self
            .worker_node_id
            .is_some_and(|worker_id| worker_id != node_id)
            || self
                .worker_tenant_id
                .as_deref()
                .is_some_and(|worker| worker != tenant_id)
        {
            return Err(BusError::Lease(format!(
                "worker cannot refresh lease {tenant_id}/{node_id}"
            )));
        }
        let key = subjects::kv_lease(tenant_id, node_id);
        self.leases_kv
            .put(&self.js, key, Bytes::copy_from_slice(registration))
            .await
            .map_err(|error| BusError::Lease(format!("refresh {tenant_id}/{node_id}: {error}")))?;
        Ok(())
    }

    async fn is_alive(&self, node_id: u64) -> Result<bool> {
        self.is_tenant_node_alive(minga_state::types::DEFAULT_TENANT_ID, node_id)
            .await
    }

    async fn is_tenant_node_alive(&self, tenant_id: &str, node_id: u64) -> Result<bool> {
        validate_tenant_id(tenant_id)?;
        if self
            .worker_node_id
            .is_some_and(|worker_id| worker_id != node_id)
            || self
                .worker_tenant_id
                .as_deref()
                .is_some_and(|worker| worker != tenant_id)
        {
            return Err(BusError::Lease(format!(
                "worker cannot query lease {tenant_id}/{node_id}"
            )));
        }
        Ok(self
            .leases_kv
            .get(&subjects::kv_lease(tenant_id, node_id))
            .await
            .map_err(|error| BusError::Lease(format!("get {tenant_id}/{node_id}: {error}")))?
            .is_some())
    }

    async fn list_alive_nodes(&self) -> Result<HashSet<u64>> {
        Ok(self
            .list_tenant_alive_nodes()
            .await?
            .into_iter()
            .map(|(_, node)| node)
            .collect())
    }

    async fn list_tenant_alive_nodes(&self) -> Result<HashSet<(String, u64)>> {
        self.require_manager("list leases")?;
        let mut keys = self
            .leases_kv
            .store("list leases")?
            .keys()
            .await
            .map_err(|error| BusError::Lease(format!("list: {error}")))?;
        let mut nodes = HashSet::new();
        while let Some(key) = keys.next().await {
            let key = key.map_err(|error| BusError::Lease(format!("list key: {error}")))?;
            if let Some((tenant_id, node_id)) = subjects::parse_kv_lease(&key) {
                nodes.insert((tenant_id.to_owned(), node_id));
            }
        }
        Ok(nodes)
    }

    async fn watch_leases(&self) -> Result<KvStream> {
        self.require_manager("watch leases")?;
        // Lease entries have history=1, so replay the current snapshot before
        // streaming new leases. Managers can start or regain leadership after
        // nodes have already joined.
        let watcher = self
            .leases_kv
            .store("watch leases")?
            .watch_all_from_revision(1)
            .await
            .map_err(|e| BusError::Lease(format!("watch: {e}")))?;

        let stream = watcher.filter_map(|entry_result| async move {
            match entry_result {
                Ok(entry) => {
                    let op = match entry.operation {
                        KvOperation::Put => KvOp::Put,
                        KvOperation::Delete | KvOperation::Purge => KvOp::Delete,
                    };
                    let value = (op == KvOp::Put).then(|| entry.value.to_vec());
                    Some(KvEvent {
                        key: entry.key,
                        value,
                        op,
                    })
                }
                Err(error) => {
                    tracing::warn!(error = %error, "lease watch error");
                    None
                }
            }
        });
        Ok(Box::pin(stream))
    }

    async fn request(&self, subject: &str, payload: &[u8], _timeout: Duration) -> Result<Vec<u8>> {
        self.require_manager("send requests")?;
        // async-nats handles timeout internally via its own configuration.
        let msg = self
            .client
            .request(subject.to_string(), Bytes::copy_from_slice(payload))
            .await
            .map_err(|e| BusError::Connection(format!("request: {e}")))?;
        Ok(msg.payload.to_vec())
    }

    async fn subscribe_requests(&self, subject: &str) -> Result<RequestStream> {
        self.require_manager("subscribe to requests")?;
        let subscriber = self
            .client
            .subscribe(subject.to_string())
            .await
            .map_err(|e| BusError::Subscribe(format!("subscribe: {e}")))?;

        let request_stream = subscriber.map(|msg| BusRequest {
            reply_subject: msg.reply.map(|s| s.to_string()).unwrap_or_default(),
            payload: msg.payload.to_vec(),
        });

        Ok(Box::pin(request_stream))
    }

    async fn update_account_claim(&self, account_jwt: &str) -> Result<()> {
        self.require_manager("update NATS account claims")?;
        let system_client = self.system_client.get().ok_or_else(|| {
            BusError::Connection("SYS-account credentials are not configured".to_string())
        })?;
        if account_jwt.trim().is_empty() {
            return Err(BusError::Publish("account JWT cannot be empty".to_string()));
        }
        let response = system_client
            .request(
                "$SYS.REQ.CLAIMS.UPDATE".to_string(),
                Bytes::copy_from_slice(account_jwt.as_bytes()),
            )
            .await
            .map_err(|error| BusError::Connection(format!("account claim update: {error}")))?;
        let response = String::from_utf8_lossy(&response.payload);
        if !response.contains("jwt updated") {
            return Err(BusError::Other(format!(
                "full resolver did not confirm account claim update: {response}"
            )));
        }
        Ok(())
    }
    async fn check_tenant_request_quota(
        &self,
        tenant_id: &str,
        window_start: u64,
        limit: u64,
    ) -> Result<bool> {
        self.require_manager("update tenant API quotas")?;
        minga_state::types::Tenant::validate_id(tenant_id)
            .map_err(|error| BusError::Other(format!("invalid tenant ID: {error}")))?;
        if limit == 0 {
            return Ok(false);
        }
        self.ensure_tenant_resources(tenant_id).await?;
        let bucket = format!("MINGA_USAGE_{tenant_id}");
        let store = self
            .js
            .get_key_value(&bucket)
            .await
            .map_err(|error| BusError::Kv(format!("open {bucket}: {error}")))?;
        let key = format!("internal.api-rate.{window_start}");
        for _ in 0..16 {
            let entry = store
                .entry(key.clone())
                .await
                .map_err(|error| BusError::Kv(format!("{bucket}/{key}: {error}")))?;
            match entry {
                Some(entry) => {
                    let count = std::str::from_utf8(&entry.value)
                        .ok()
                        .and_then(|value| value.parse::<u64>().ok())
                        .ok_or_else(|| {
                            BusError::Kv(format!("{bucket}/{key} has an invalid counter"))
                        })?;
                    if count >= limit {
                        return Ok(false);
                    }
                    if store
                        .update(&key, Bytes::from((count + 1).to_string()), entry.revision)
                        .await
                        .is_ok()
                    {
                        return Ok(true);
                    }
                }
                None => {
                    if store.create(&key, Bytes::from_static(b"1")).await.is_ok() {
                        return Ok(true);
                    }
                }
            }
        }
        Err(BusError::Kv(format!(
            "{bucket}/{key} compare-and-set contention exceeded"
        )))
    }
    async fn reply(&self, reply_subject: &str, payload: &[u8]) -> Result<()> {
        self.require_manager("send replies")?;
        self.client
            .publish(reply_subject.to_string(), Bytes::copy_from_slice(payload))
            .await
            .map_err(|e| BusError::Publish(format!("reply: {e}")))?;
        Ok(())
    }

    async fn publish_log(&self, task_id: &str, entry: &LogEntry) -> Result<()> {
        let node_id = self.worker_node_id.unwrap_or(0);
        self.publish_node_log(node_id, task_id, entry).await
    }

    async fn publish_node_log(&self, node_id: u64, task_id: &str, entry: &LogEntry) -> Result<()> {
        let tenant_id = self
            .worker_tenant_id
            .as_deref()
            .unwrap_or(minga_state::types::DEFAULT_TENANT_ID);
        self.publish_tenant_node_log(tenant_id, node_id, task_id, entry)
            .await
    }
    async fn publish_tenant_node_log(
        &self,
        tenant_id: &str,
        node_id: u64,
        task_id: &str,
        entry: &LogEntry,
    ) -> Result<()> {
        validate_tenant_id(tenant_id)?;
        if self
            .worker_tenant_id
            .as_deref()
            .is_some_and(|worker| worker != tenant_id)
        {
            return Err(BusError::Publish(
                "worker cannot publish to another tenant's log stream".into(),
            ));
        }
        if self.worker_node_id.is_some_and(|worker| worker != node_id) {
            return Err(BusError::Publish(format!(
                "worker cannot publish logs for node {node_id}"
            )));
        }
        if entry.task_id != task_id {
            return Err(BusError::Publish(
                "log subject task ID does not match entry".into(),
            ));
        }
        if self.worker_node_id.is_none() {
            self.ensure_tenant_resources(tenant_id).await?;
        }
        let subject = subjects::node_task_log(tenant_id, node_id, task_id);
        let payload = entry.to_bytes()?;
        self.js
            .publish(subject, Bytes::from(payload))
            .await
            .map_err(|error| BusError::Publish(format!("tenant log: {error}")))?
            .await
            .map_err(|error| BusError::Publish(format!("tenant log ack: {error}")))?;
        Ok(())
    }

    async fn subscribe_logs(&self, task_id: &str) -> Result<LogEventStream> {
        self.subscribe_tenant_logs(minga_state::types::DEFAULT_TENANT_ID, task_id)
            .await
    }
    async fn subscribe_tenant_logs(
        &self,
        tenant_id: &str,
        task_id: &str,
    ) -> Result<LogEventStream> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("subscribe to tenant logs")?;
        self.ensure_tenant_resources(tenant_id).await?;
        let stream_name = format!("MINGA_LOGS_{tenant_id}");
        let stream = self
            .js
            .get_stream(&stream_name)
            .await
            .map_err(|error| BusError::Subscribe(format!("get {stream_name}: {error}")))?;
        let filter = if task_id == "*" {
            subjects::tenant_log_wildcard(tenant_id)
        } else {
            format!("minga.{tenant_id}.log.node.*.{task_id}")
        };
        let consumer = stream
            .create_consumer(bounded(PullConsumerConfig {
                filter_subjects: vec![filter],
                deliver_policy: DeliverPolicy::New,
                ..Default::default()
            }))
            .await
            .map_err(|error| {
                BusError::Subscribe(format!("create {stream_name} consumer: {error}"))
            })?;
        let messages = consumer
            .messages()
            .await
            .map_err(|error| BusError::Subscribe(format!("{stream_name} messages: {error}")))?;
        let client = self.client.clone();
        let log_stream = messages.filter_map(move |message| {
            let client = client.clone();
            async move {
                match message {
                    Ok(message) => match LogEntry::from_bytes(&message.payload) {
                        Ok(entry) => {
                            if let Err(error) = message.ack().await {
                                tracing::warn!(error = %error, "tenant log ack failed");
                            }
                            Some(entry)
                        }
                        Err(error) => {
                            reject(&client, &message, "tenant logs", &error).await;
                            None
                        }
                    },
                    Err(error) => {
                        tracing::warn!(error = %error, "tenant log stream error");
                        None
                    }
                }
            }
        });
        Ok(Box::pin(log_stream))
    }

    async fn log_history(&self, task_id: &str, tail: usize) -> Result<Vec<LogEntry>> {
        self.tenant_log_history(minga_state::types::DEFAULT_TENANT_ID, task_id, tail)
            .await
    }
    async fn tenant_log_history(
        &self,
        tenant_id: &str,
        task_id: &str,
        tail: usize,
    ) -> Result<Vec<LogEntry>> {
        validate_tenant_id(tenant_id)?;
        self.require_manager("read tenant log history")?;
        self.ensure_tenant_resources(tenant_id).await?;
        let stream_name = format!("MINGA_LOGS_{tenant_id}");
        let stream = self
            .js
            .get_stream(&stream_name)
            .await
            .map_err(|error| BusError::Subscribe(format!("get {stream_name}: {error}")))?;
        let filter = if task_id == "*" {
            subjects::tenant_log_wildcard(tenant_id)
        } else {
            format!("minga.{tenant_id}.log.node.*.{task_id}")
        };
        let mut consumer = stream
            .create_consumer(PullConsumerConfig {
                filter_subjects: vec![filter],
                ack_policy: AckPolicy::None,
                deliver_policy: DeliverPolicy::All,
                ..Default::default()
            })
            .await
            .map_err(|error| {
                BusError::Subscribe(format!("create {stream_name} consumer: {error}"))
            })?;
        let mut remaining = consumer
            .info()
            .await
            .map_err(|error| BusError::Subscribe(format!("{stream_name} consumer info: {error}")))?
            .num_pending as usize;
        let wanted = if tail == 0 {
            remaining
        } else {
            tail.min(remaining)
        };
        let mut entries = VecDeque::with_capacity(wanted);
        while remaining > 0 {
            let mut batch = consumer
                .fetch()
                .max_messages(remaining.min(200))
                .expires(Duration::from_secs(5))
                .messages()
                .await
                .map_err(|error| BusError::Subscribe(format!("fetch {stream_name}: {error}")))?;
            let mut received = 0;
            while let Some(message) = batch.next().await {
                let message = message
                    .map_err(|error| BusError::Subscribe(format!("{stream_name}: {error}")))?;
                received += 1;
                if let Ok(entry) = LogEntry::from_bytes(&message.payload) {
                    if wanted > 0 && entries.len() == wanted {
                        entries.pop_front();
                    }
                    entries.push_back(entry);
                }
            }
            if received == 0 {
                break;
            }
            remaining = remaining.saturating_sub(received);
        }
        Ok(entries.into_iter().collect())
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// How many messages matching `filter` the stream holds from `start` on,
/// read from a short-lived consumer's pending count (no messages are fetched).
async fn pending_from(
    stream: &async_nats::jetstream::stream::Stream,
    filter: &str,
    start: u64,
) -> Result<u64> {
    let mut consumer = stream
        .create_consumer(PullConsumerConfig {
            filter_subjects: vec![filter.to_owned()],
            ack_policy: AckPolicy::None,
            deliver_policy: DeliverPolicy::ByStartSequence {
                start_sequence: start,
            },
            inactive_threshold: Duration::from_secs(5),
            ..Default::default()
        })
        .await
        .map_err(|error| BusError::Subscribe(format!("event tail probe: {error}")))?;
    let pending = consumer
        .info()
        .await
        .map_err(|error| BusError::Subscribe(format!("event tail probe info: {error}")))?
        .num_pending;
    // Best effort: the inactivity threshold removes it anyway.
    let _ = stream.delete_consumer(&consumer.cached_info().name).await;
    Ok(pending)
}

/// The stream sequence of the `limit`-th newest message matching `filter`,
/// or the first sequence when fewer match. A binary search over sequences:
/// about log2(stream length) pending-count probes, no payloads.
async fn tenant_tail_start(
    stream: &async_nats::jetstream::stream::Stream,
    filter: &str,
    limit: u64,
) -> Result<u64> {
    let state = &stream.cached_info().state;
    let (first, last) = (state.first_sequence.max(1), state.last_sequence);
    if last < first || pending_from(stream, filter, first).await? <= limit {
        return Ok(first);
    }
    // Invariant: at least `limit` matching messages from `low` on.
    let (mut low, mut high) = (first, last);
    while low < high {
        let mid = low + (high - low).div_ceil(2);
        if pending_from(stream, filter, mid).await? >= limit {
            low = mid;
        } else {
            high = mid - 1;
        }
    }
    Ok(low)
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Splits a comma-separated seed list into the URLs async-nats accepts.
/// Whether `key` uses the layout from before tenant-first names
/// (`node.<id>.…`). A tenant named `node` writes `node.node.<id>.…`, so the
/// second segment being numeric tells them apart.
fn is_legacy_key(key: &str) -> bool {
    let mut parts = key.split('.');
    parts.next() == Some("node")
        && parts
            .next()
            .is_some_and(|id| !id.is_empty() && id.bytes().all(|b| b.is_ascii_digit()))
}

/// Purges keys no reader uses since tenant-first names: task status and
/// assignments from before the upgrade would otherwise stay forever. This is
/// housekeeping, so a failure is logged and the connection proceeds.
async fn purge_legacy_keys(kv: &jetstream::kv::Store) {
    let keys: Vec<String> = match kv.keys().await {
        Ok(keys) => {
            keys.filter_map(|key| async move { key.ok() })
                .collect()
                .await
        }
        Err(error) => {
            tracing::warn!(bucket = %kv.name, %error, "cannot list keys to purge legacy entries");
            return;
        }
    };
    let mut purged = 0usize;
    for key in keys.iter().filter(|key| is_legacy_key(key)) {
        match kv.purge(key).await {
            Ok(()) => purged += 1,
            Err(error) => {
                tracing::warn!(bucket = %kv.name, %key, %error, "cannot purge legacy key")
            }
        }
    }
    if purged > 0 {
        tracing::info!(bucket = %kv.name, purged, "purged pre-tenant keys");
    }
}

/// Worker connections use a tenant- and node-scoped inbox; their ACL denies
/// the shared `_INBOX.>`.
fn worker_options(
    options: async_nats::ConnectOptions,
    node_id: u64,
    tenant_id: &str,
) -> async_nats::ConnectOptions {
    options
        .ignore_discovered_servers()
        .custom_inbox_prefix(crate::subjects::worker_inbox_prefix(tenant_id, node_id))
}

fn seed_list(url: &str) -> Vec<&str> {
    url.split(',').map(str::trim).collect()
}

/// Makes `config` an explicit-ack consumer with bounded, backed-off
/// redelivery, so a poison message cannot redeliver forever.
fn bounded(config: PullConsumerConfig) -> PullConsumerConfig {
    PullConsumerConfig {
        ack_policy: AckPolicy::Explicit,
        max_deliver: MAX_DELIVER,
        backoff: REDELIVERY_BACKOFF.to_vec(),
        ..config
    }
}

/// How a message whose handling failed is settled.
#[derive(Debug, PartialEq)]
enum Rejection {
    /// Poison: it will never succeed, stop redelivery now.
    Term(String),
    /// Transient: redeliver after a delay.
    Nak(Duration),
}

fn rejection_for(err: &BusError) -> Rejection {
    match err {
        BusError::Serialization(reason) => Rejection::Term(reason.clone()),
        _ => Rejection::Nak(NAK_DELAY),
    }
}

/// Terms poison messages and delays transient failures without retaining a
/// separate dead-letter stream.
async fn reject(client: &Client, msg: &jetstream::Message, topic: &str, err: &BusError) {
    let delivered = msg.info().map(|info| info.delivered).unwrap_or(0);
    let result = match rejection_for(err) {
        Rejection::Term(reason) => match &msg.reply {
            Some(reply) => client
                .publish(reply.clone(), Bytes::from(format!("+TERM {reason}")))
                .await
                .map(|_| ())
                .map_err(|error| error.to_string()),
            None => Err("no reply subject".to_string()),
        },
        Rejection::Nak(delay) => msg
            .ack_with(AckKind::Nak(Some(delay)))
            .await
            .map_err(|error| error.to_string()),
    };
    match result {
        Ok(()) if delivered >= MAX_DELIVER => {
            tracing::warn!(topic, subject = %msg.subject, delivered, error = %err, "message delivery limit reached");
        }
        Ok(()) => {}
        Err(error) => {
            tracing::warn!(topic, subject = %msg.subject, error, "reject failed; JetStream will redeliver after the ack wait");
        }
    }
}

fn validate_tenant_id(tenant_id: &str) -> Result<()> {
    minga_state::types::Tenant::validate_id(tenant_id)
        .map_err(|error| BusError::Other(format!("invalid tenant ID: {error}")))
}

/// Whether `error` is the transient answer of a stream whose leader is not
/// elected yet — `503 no responders` (#284) — rather than a real failure.
fn is_stream_leaderless(error: &BusError) -> bool {
    let text = error.to_string();
    text.contains("503") && text.contains("no responders")
}

#[cfg(test)]
mod legacy_key_tests {
    use super::is_legacy_key;

    #[test]
    fn only_pre_tenant_node_keys_are_legacy() {
        assert!(is_legacy_key("node.7.task.web"));
        assert!(is_legacy_key("node.7"));
        assert!(is_legacy_key("node.12.wg"));
        assert!(!is_legacy_key("node.node.7.task.web"), "tenant named node");
        assert!(!is_legacy_key("default.node.7.task.web"));
        assert!(!is_legacy_key("internal.node-join.7"));
        assert!(!is_legacy_key("node."));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_consumer_caps_redelivery() {
        let config = bounded(PullConsumerConfig {
            ack_policy: AckPolicy::None,
            ..Default::default()
        });
        assert_eq!(config.ack_policy, AckPolicy::Explicit);
        assert_eq!(config.max_deliver, MAX_DELIVER);
        // JetStream rejects a consumer whose backoff list is not shorter
        // than max_deliver.
        assert!((config.backoff.len() as i64) < config.max_deliver);
        assert_eq!(config.backoff[0], Duration::from_secs(30));
    }

    #[test]
    fn decode_errors_are_poison_others_are_transient() {
        assert_eq!(
            rejection_for(&BusError::Serialization("bad".into())),
            Rejection::Term("bad".into())
        );
        assert_eq!(
            rejection_for(&BusError::Other("handler busy".into())),
            Rejection::Nak(NAK_DELAY)
        );
    }

    #[test]
    fn api_level_warning_only_reports_levels_below_four() {
        assert_eq!(
            api_level_warning(0, "2.10.22").as_deref(),
            Some(
                "NATS server 2.10.22 reports JetStream API level 0; Minga requires API level 4 and is tested only on NATS 2.14 and 2.15"
            )
        );
        assert_eq!(
            api_level_warning(3, "2.14.0").as_deref(),
            Some(
                "NATS server 2.14.0 reports JetStream API level 3; Minga requires API level 4 and is tested only on NATS 2.14 and 2.15"
            )
        );
        assert_eq!(api_level_warning(4, "2.14.10"), None);
        assert_eq!(api_level_warning(5, "2.15.3"), None);
    }

    // -- File store capacity (issue #261), against a real nats-server -------

    struct TestServer {
        child: std::process::Child,
        url: String,
        _dir: tempfile::TempDir,
    }

    impl Drop for TestServer {
        fn drop(&mut self) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    fn nats_server_bin() -> std::path::PathBuf {
        if let Ok(path) = std::env::var("MINGA_NATS_SERVER_BIN") {
            return std::path::PathBuf::from(path);
        }
        std::env::var("PATH")
            .unwrap_or_default()
            .split(':')
            .map(|dir| std::path::PathBuf::from(dir).join("nats-server"))
            .chain(
                [
                    "/usr/local/bin/nats-server",
                    "/opt/homebrew/bin/nats-server",
                ]
                .into_iter()
                .map(std::path::PathBuf::from),
            )
            .find(|path| path.exists())
            .expect("nats-server binary not found - install it to run the capacity tests")
    }

    fn start_nats_server(dir: tempfile::TempDir, max_file_store: &str) -> TestServer {
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let port = free_port();
        let config = format!(
            "listen: 127.0.0.1:{port}\nhttp: 127.0.0.1:{}\njetstream {{ store_dir: \"{}\", \
             max_memory_store: 64MB, max_file_store: {max_file_store} }}\n",
            free_port(),
            dir.path().join("jetstream").display()
        );
        let conf = dir.path().join("server.conf");
        std::fs::write(&conf, config).unwrap();
        let mut child = std::process::Command::new(nats_server_bin())
            .arg("-c")
            .arg(&conf)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .expect("spawn nats-server");
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            if let Ok(Some(status)) = child.try_wait() {
                panic!("nats-server exited early: {status}");
            }
            if std::net::TcpStream::connect(("127.0.0.1", port)).is_ok() {
                break;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "nats-server did not start"
            );
            std::thread::sleep(Duration::from_millis(50));
        }
        TestServer {
            child,
            url: format!("nats://127.0.0.1:{port}"),
            _dir: dir,
        }
    }

    #[tokio::test]
    async fn minga_events_is_capped_in_bytes() {
        let dir = tempfile::tempdir().unwrap();
        let server = start_nats_server(dir, "8GB");
        let bus = NatsBus::connect(&server.url).await.unwrap();
        let mut stream = bus.js.get_stream("MINGA_EVENTS").await.unwrap();
        let info = stream.info().await.unwrap();
        assert_eq!(info.config.max_bytes, MINGA_EVENTS_MAX_BYTES);
    }

    #[tokio::test]
    async fn tenant_creation_is_refused_before_the_store_fills_and_the_cap_raises_the_limit() {
        let dir = tempfile::tempdir().unwrap();
        let server = start_nats_server(dir, "16GB");
        let bus = NatsBus::connect(&server.url).await.unwrap();
        assert_eq!(bus.max_file_store(), DEFAULT_MAX_FILE_STORE);

        // 3 GiB cap: one tenant fits (1 GiB shared + 1088 MiB), the second
        // is refused with the store size and the total reserved named.
        let store = 3 * 1024 * 1024 * 1024i64;
        bus.set_max_file_store(store);
        bus.check_tenant_capacity("t1").await.unwrap();
        bus.ensure_tenant_resources("t1").await.unwrap();
        let error = bus.check_tenant_capacity("t2").await.unwrap_err();
        let BusError::Capacity(message) = &error else {
            panic!("expected Capacity, got {error:?}");
        };
        let reserved = SHARED_STREAM_RESERVATION + 2 * TENANT_STREAM_RESERVATION;
        assert!(message.contains(&store.to_string()), "{message}");
        assert!(message.contains(&reserved.to_string()), "{message}");

        // Raising the cap raises the tenant limit with it.
        bus.set_max_file_store(4 * 1024 * 1024 * 1024);
        bus.check_tenant_capacity("t2").await.unwrap();
    }

    #[tokio::test]
    async fn the_default_8gib_store_fits_six_tenants_and_refuses_the_seventh() {
        let dir = tempfile::tempdir().unwrap();
        let server = start_nats_server(dir, "8GB");
        let bus = NatsBus::connect(&server.url).await.unwrap();
        for i in 0..6 {
            bus.ensure_tenant_resources(&format!("t{i}")).await.unwrap();
        }
        // 1 GiB shared + 6 x 1088 MiB fits; one more tenant does not.
        let error = bus.check_tenant_capacity("t6").await.unwrap_err();
        assert!(matches!(error, BusError::Capacity(_)), "{error:?}");
        bus.set_max_file_store(16 * 1024 * 1024 * 1024);
        bus.check_tenant_capacity("t6").await.unwrap();
    }
}
