//! Node supervisor: the reconcile loop that runs tasks on this node.
//!
//! The supervisor consumes assignment records from MINGA_ASSIGN, executes
//! them through the container [`Runtime`], and reports actual state over
//! the bus.
//!
//! Task status is published to MINGA_STATUS, not Raft. Per the architecture
//! principle: "Only desired state and placement go through Raft. Heartbeats,
//! task status and agent run steps go through JetStream."
//!

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use minga_bus::{
    subjects, EventBus, KvStream, LogEntry, LogStream, TaskActualState, TaskStatusReport,
};
use minga_state::types::{
    unix_now, NetworkAssignment, NodeId, RestartCondition, TaskAssignment, TaskId, TaskSpec,
    TaskState, WorkloadKind,
};
use thiserror::Error;
use tokio::sync::{Mutex, Notify};

use crate::agent::{AgentError, AgentExecutor, AgentStatus};
use crate::failure::{self, Failure};
use crate::health::{self, Health};
use crate::runtime::{ContainerStatus, Runtime, RuntimeError};

#[derive(Clone)]
pub struct Assignments {
    bus: Arc<dyn EventBus>,
    prefix: String,
    node_id: Option<NodeId>,
    tenant_id: String,
}

impl Assignments {
    pub fn new(bus: Arc<dyn EventBus>, node_id: Option<NodeId>) -> Self {
        Self::new_for_tenant(bus, node_id, minga_state::types::DEFAULT_TENANT_ID)
    }

    pub fn new_for_tenant(
        bus: Arc<dyn EventBus>,
        node_id: Option<NodeId>,
        tenant_id: &str,
    ) -> Self {
        let prefix = node_id
            .map(|id| subjects::kv_assignment_node_prefix(tenant_id, id))
            .unwrap_or_default();
        Self {
            bus,
            prefix,
            node_id,
            tenant_id: tenant_id.to_owned(),
        }
    }

    pub async fn list(&self) -> Result<Vec<TaskAssignment>, String> {
        let entries = self
            .bus
            .list_assignments(&self.prefix)
            .await
            .map_err(|e| e.to_string())?;
        entries
            .into_iter()
            .filter(|(key, _)| key.starts_with(&format!("{}.node.", self.tenant_id)))
            .map(|(key, bytes)| {
                let assignment: TaskAssignment = minga_state::codec::decode_wire(&bytes)
                    .map_err(|e| format!("invalid assignment {key}: {e}"))?;
                if self.node_id.is_some_and(|node| assignment.node_id != node)
                    || key
                        != subjects::kv_assignment_task(
                            &self.tenant_id,
                            assignment.node_id,
                            &assignment.task_id,
                        )
                {
                    return Err(format!("assignment key/value mismatch: {key}"));
                }
                Ok(assignment)
            })
            .collect()
    }

    pub async fn watch(&self) -> Result<KvStream, String> {
        self.bus
            .watch_assignments(&self.prefix)
            .await
            .map_err(|e| e.to_string())
    }

    pub async fn networks(&self, node_id: NodeId) -> Result<Vec<NetworkAssignment>, String> {
        let entries = self
            .bus
            .list_assignments(&subjects::kv_assignment_node_network_prefix(
                &self.tenant_id,
                node_id,
            ))
            .await
            .map_err(|e| e.to_string())?;
        entries
            .into_iter()
            .map(|(key, bytes)| {
                let assignment: NetworkAssignment = minga_state::codec::decode_wire(&bytes)
                    .map_err(|e| format!("invalid network assignment {key}: {e}"))?;
                if key
                    != subjects::kv_assignment_network(
                        &self.tenant_id,
                        node_id,
                        &assignment.network.id,
                    )
                {
                    return Err(format!("network assignment key/value mismatch: {key}"));
                }
                Ok(assignment)
            })
            .collect()
    }

    pub async fn ingress(&self) -> Result<Vec<minga_state::types::IngressAssignment>, String> {
        let Some(node_id) = self.node_id else {
            return Ok(Vec::new());
        };
        let prefix = subjects::kv_assignment_ingress_prefix(&self.tenant_id, node_id);
        self.bus
            .list_assignments(&prefix)
            .await
            .map_err(|e| e.to_string())?
            .into_iter()
            .map(|(key, bytes)| {
                let assignment: minga_state::types::IngressAssignment =
                    minga_state::codec::decode_wire(&bytes)
                        .map_err(|e| format!("invalid ingress assignment {key}: {e}"))?;
                if key
                    != subjects::kv_assignment_ingress(
                        &self.tenant_id,
                        node_id,
                        assignment.published,
                        &assignment.protocol,
                    )
                    || assignment.published == 0
                    || !matches!(assignment.protocol.as_str(), "tcp" | "udp" | "sctp")
                    || assignment.backends.is_empty()
                    || assignment.backends.iter().any(|backend| {
                        backend.ip.parse::<std::net::Ipv4Addr>().is_err()
                            || backend.target_port == 0
                    })
                {
                    return Err(format!("invalid ingress assignment: {key}"));
                }
                Ok(assignment)
            })
            .collect()
    }
}
#[derive(Debug, Error)]
pub enum SupervisorError {
    #[error("runtime error: {0}")]
    Runtime(#[from] RuntimeError),
    #[error("agent error: {0}")]
    Agent(#[from] AgentError),
    #[error("bus error: {0}")]
    Bus(String),
}

/// Tracks which tasks have been started on this node and their container IDs.
type RunningTasks = Arc<Mutex<HashMap<TaskId, String>>>;

/// Tracks agent task IDs currently running on this node.
type RunningAgents = Arc<Mutex<HashSet<TaskId>>>;

/// Tracks the last published log sequence number per task.
///
/// The cursor is the `seq` field of the last [`ContainerLog`] published to
/// the bus. Because the ring assigns monotonically increasing sequence numbers,
/// the publisher can skip chunks with `seq <= cursor` even after older chunks
/// are evicted from the ring. A cursor of 0 means nothing has been published.
type LogOffsets = Arc<Mutex<HashMap<TaskId, u64>>>;

/// Tracks restart state for a failed task.
#[derive(Debug, Clone)]
struct RestartState {
    /// Number of restart attempts so far.
    attempts: u32,
    /// When the next restart should happen.
    next_retry: std::time::Instant,
    /// When the current run started (the last restart, or the first failure).
    /// A run longer than the policy's window resets `attempts`, as in Swarm.
    last_start: std::time::Instant,
    /// The task spec (needed to restart).
    spec: TaskSpec,
    /// Owning service, for the restarted agent's egress identity.
    service_id: String,
}

/// Resets the attempt count of `state` when its run lasted at least
/// `window_secs`, so crashes spread out over time never exhaust
/// `max_attempts`. Returns true when the count was reset.
fn reset_attempts_past_window(state: &mut RestartState, window_secs: Option<u64>) -> bool {
    let Some(window) = window_secs else {
        return false;
    };
    if state.attempts > 0 && state.last_start.elapsed() >= Duration::from_secs(window) {
        state.attempts = 0;
        true
    } else {
        false
    }
}

/// Records one more failed start of `task_id` and schedules its next try.
fn back_off_start(backoff: &mut HashMap<TaskId, StartBackoff>, task_id: &TaskId) {
    let failures = backoff.get(task_id).map_or(0, |b| b.failures) + 1;
    let delay = start_backoff_delay(failures);
    tracing::info!(task = %task_id, failures, ?delay, "assigned start failed; backing off");
    backoff.insert(
        task_id.clone(),
        StartBackoff {
            failures,
            next_retry: std::time::Instant::now() + delay,
        },
    );
}

/// Tracks restart state per task ID.
type RestartStates = Arc<Mutex<HashMap<TaskId, RestartState>>>;

/// First retry delay after a failed assigned start; doubles per failure.
const START_BACKOFF_BASE: Duration = Duration::from_secs(2);
/// Longest wait between retries of a failed assigned start.
const START_BACKOFF_MAX: Duration = Duration::from_secs(300);
/// Consecutive UNKNOWN state reads after which a task is reported failed.
const UNKNOWN_PASSES_BEFORE_FAILED: u32 = 5;

/// Why a restart pass treated a tracked task as terminated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Termination {
    /// The runtime reported an exit (with an exit code when it has one).
    Exited,
    /// The runtime kept answering UNKNOWN until the pass budget ran out.
    Unknown,
    /// The task is gone from the runtime (containerd `NotFound`).
    Gone,
}

/// Failed assigned starts for one task, cleared by a successful start.
#[derive(Debug, Clone, Copy)]
struct StartBackoff {
    failures: u32,
    next_retry: std::time::Instant,
}

/// Delay before the next start after `failures` consecutive failed starts:
/// 2 s, 4 s, 8 s, ... capped at 5 minutes.
fn start_backoff_delay(failures: u32) -> Duration {
    START_BACKOFF_BASE
        .saturating_mul(1u32 << failures.saturating_sub(1).min(16))
        .min(START_BACKOFF_MAX)
}

/// Node networking for the supervisor: DNS service discovery backed by
/// MINGA_ASSIGN network records. The data plane itself (netns/bridges) is
/// applied by the container runtime.
#[cfg(target_os = "linux")]
pub struct SupervisorNetworking {
    setup: Arc<crate::netns::NetworkSetup>,
    dns_store: Arc<std::sync::RwLock<minga_net::ScopedDnsStore>>,
    upstream: Option<std::net::SocketAddr>,
    server: std::sync::Mutex<Option<minga_net::DnsServer>>,
}

#[cfg(target_os = "linux")]
impl SupervisorNetworking {
    pub fn new(
        setup: Arc<crate::netns::NetworkSetup>,
        upstream: Option<std::net::SocketAddr>,
    ) -> Self {
        Self {
            setup,
            dns_store: Arc::new(std::sync::RwLock::new(minga_net::ScopedDnsStore::new())),
            upstream,
            server: std::sync::Mutex::new(None),
        }
    }
}

/// Builds DNS records from MINGA_ASSIGN network/DNS entries, one store per
/// network. Only networks with a task on this node are published: the
/// resolver listens on those gateways, and names from networks this node does
/// not serve must not leak. A local task is attached to every network it is
/// on (by task ID), so it resolves each of them through the one gateway its
/// `resolv.conf` names, and to nothing outside them.
#[cfg(any(target_os = "linux", test))]
fn build_dns_store(
    assignments: &[NetworkAssignment],
    node_id: NodeId,
) -> minga_net::ScopedDnsStore {
    let served = || {
        assignments
            .iter()
            .filter(|assignment| assignment.tasks.iter().any(|task| task.node_id == node_id))
    };
    let mut networks_of: std::collections::HashMap<&str, Vec<&str>> =
        std::collections::HashMap::new();
    for assignment in served() {
        for task in assignment
            .tasks
            .iter()
            .filter(|task| task.node_id == node_id)
        {
            networks_of
                .entry(&task.task_id)
                .or_default()
                .push(&assignment.network.id);
        }
    }

    let mut store = minga_net::ScopedDnsStore::new();
    for assignment in served() {
        let network = assignment.network.id.as_str();
        for task in &assignment.tasks {
            let Ok(ip) = task.ip.parse::<std::net::Ipv4Addr>() else {
                continue;
            };
            if task.node_id == node_id {
                for joined in &networks_of[task.task_id.as_str()] {
                    store.attach(ip, joined);
                }
            }
            let records = store.network_mut(network);
            // `service_name` is the bare Compose name; the scheduler owns
            // that. Docker semantics: it resolves as a record of its own,
            // because musl images do not apply `search` domains.
            records.add(&task.service_name, ip);
            records.add(format!("tasks.{}", task.service_name), ip);
            // v1.3.0-rc.1 resolved only `<stack>.<service>`; stacks edited
            // to that form keep working.
            if !task.stack.is_empty() {
                records.add(format!("{}.{}", task.stack, task.service_name), ip);
            }
            records.add(
                minga_net::dns::service_fqdn(&task.service_name, &task.stack),
                ip,
            );
            records.add(
                minga_net::dns::task_fqdn(&task.task_id, &task.service_name, &task.stack),
                ip,
            );
        }
    }
    store
}

/// Bounded capacity of the log ship buffer, in chunks. When the bus is slow
/// or down and the buffer fills, the oldest chunk is dropped and counted
/// (#276).
const LOG_SHIP_BUFFER_CAPACITY: usize = 1024;

/// Bounded buffer of log chunks waiting to be published to the bus.
///
/// `stream_logs` only enqueues here; a background task drains the queue and
/// performs the (potentially blocking) JetStream publish+ack, so the
/// reconcile pass never waits on the bus and `check_restarts` runs on time
/// even during a NATS outage (#276). When the buffer is full the oldest
/// chunk is dropped and counted in `minga_log_chunks_dropped_total`.
struct LogShipper {
    queue: Mutex<VecDeque<LogEntry>>,
    notify: Notify,
    capacity: usize,
    /// Per-shipper drop counter, mirrored into the Prometheus metric. Kept
    /// locally so tests can assert exact deltas without global-registry
    /// pollution from other tests running in parallel.
    dropped: AtomicU64,
    /// Set once the background drain task has been spawned.
    spawned: tokio::sync::OnceCell<()>,
}

impl LogShipper {
    fn new(capacity: usize) -> Self {
        Self {
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            capacity,
            dropped: AtomicU64::new(0),
            spawned: tokio::sync::OnceCell::new(),
        }
    }

    /// Number of chunks dropped so far (buffer overflow + publish failures).
    #[cfg(test)]
    fn dropped_count(&self) -> u64 {
        self.dropped.load(Ordering::Relaxed)
    }

    fn count_drop(&self, reason: &str) {
        self.dropped.fetch_add(1, Ordering::Relaxed);
        minga_telemetry::METRICS
            .log_chunks_dropped_total
            .with_label_values(&[reason])
            .inc();
    }

    /// Enqueue a chunk for shipping. Never blocks on the bus: if the buffer
    /// is full the oldest chunk is dropped (and counted) to make room.
    async fn enqueue(&self, entry: LogEntry) {
        let mut queue = self.queue.lock().await;
        if queue.len() >= self.capacity {
            if let Some(oldest) = queue.pop_front() {
                let task_id = oldest.task_id.clone();
                self.count_drop("buffer_full");
                tracing::warn!(
                    task = %task_id,
                    "log ship buffer full; dropped oldest chunk"
                );
            }
        }
        queue.push_back(entry);
        drop(queue);
        self.notify.notify_one();
    }

    /// Pop and publish every queued chunk. Called by the background drain
    /// task; tests also call it inline (via [`Supervisor::flush_logs`]) to
    /// make the async shipper deterministic.
    async fn drain(&self, bus: &Arc<dyn EventBus>, tenant_id: &str, node_id: NodeId) {
        loop {
            let next = self.queue.lock().await.pop_front();
            let Some(entry) = next else { break };
            if let Err(e) = bus
                .publish_tenant_node_log(tenant_id, node_id, &entry.task_id, &entry)
                .await
            {
                self.count_drop("publish_failed");
                tracing::warn!(task = %entry.task_id, error = %e, "failed to publish log entry");
            }
        }
    }
}

/// Whether `report` says the task ended and `condition` does not restart it.
/// A `Failed` report without an exit code is a failed start, which is retried.
fn report_is_final(report: &TaskStatusReport, condition: &RestartCondition) -> bool {
    match report.state {
        TaskActualState::Stopped => *condition != RestartCondition::Any,
        TaskActualState::Failed => {
            *condition == RestartCondition::None && report.last_exit_code.is_some()
        }
        TaskActualState::Starting | TaskActualState::Running => false,
    }
}

/// The node supervisor. Runs a reconcile loop that converges the local
/// container/agent state with the tasks assigned to this node.
///
/// A worker supervisor reads node-scoped assignment records and reports
/// actual state over the bus. It does not consume task commands or access
/// the consensus state store.
pub struct Supervisor {
    node_id: NodeId,
    assignments: Assignments,
    runtime: Arc<dyn Runtime>,
    agent_executor: Option<Arc<dyn AgentExecutor>>,
    bus: Option<Arc<dyn EventBus>>,
    tenant_id: String,
    running: RunningTasks,
    running_agents: RunningAgents,
    log_offsets: LogOffsets,
    restart_states: RestartStates,
    /// Assigned tasks whose last start failed; skipped until `next_retry`.
    start_backoff: Mutex<HashMap<TaskId, StartBackoff>>,
    finished: Arc<Mutex<HashSet<TaskId>>>,
    /// Whether `finished` holds what an earlier process recorded
    /// ([`Supervisor::recall_finished`]).
    finished_recalled: std::sync::atomic::AtomicBool,
    task_assignments: Arc<Mutex<HashMap<TaskId, TaskAssignment>>>,
    health: Arc<Mutex<HashMap<TaskId, Health>>>,
    /// Containers that must not be adopted ([`Supervisor::must_replace`]) and
    /// whose stop failed, by container ID. Retried every pass, even after
    /// their assignment is gone; their task does not start again until they
    /// are.
    unadoptable: Mutex<HashMap<String, TaskId>>,
    /// Consecutive passes each running task's state read UNKNOWN.
    unknown_passes: Mutex<HashMap<TaskId, u32>>,
    /// Tasks failed for reading UNKNOWN too long. Their UNKNOWN container is
    /// not adopted again until a start for the task succeeds.
    gave_up_unknown: Mutex<HashSet<TaskId>>,
    /// Marked after every finished pass; `/healthz` reads it.
    progress: minga_telemetry::SupervisorProgress,
    /// Bounded log ship buffer. The reconcile pass only enqueues here; a
    /// background task publishes to the bus so restarts never wait on a
    /// slow/down JetStream (#276).
    log_shipper: Arc<LogShipper>,
    #[cfg(target_os = "linux")]
    networking: Option<SupervisorNetworking>,
}

#[derive(Default)]
struct TaskStatusUpdate {
    state: Option<TaskActualState>,
    container_id: Option<String>,
    failure: Option<Failure>,
    restart: bool,
    clear_failure: bool,
    refresh: bool,
}

impl Supervisor {
    pub fn new(assignments: Assignments, runtime: Arc<dyn Runtime>, node_id: NodeId) -> Self {
        Self::build(assignments, runtime, None, None, node_id)
    }

    pub fn with_bus(runtime: Arc<dyn Runtime>, bus: Arc<dyn EventBus>, node_id: NodeId) -> Self {
        Self::with_tenant_bus(runtime, bus, node_id, minga_state::types::DEFAULT_TENANT_ID)
    }

    pub fn with_tenant_bus(
        runtime: Arc<dyn Runtime>,
        bus: Arc<dyn EventBus>,
        node_id: NodeId,
        tenant_id: &str,
    ) -> Self {
        let assignments = Assignments::new_for_tenant(bus.clone(), Some(node_id), tenant_id);
        Self::build(assignments, runtime, Some(bus), None, node_id)
    }

    pub fn with_agent_executor(
        runtime: Arc<dyn Runtime>,
        bus: Arc<dyn EventBus>,
        agent_executor: Arc<dyn AgentExecutor>,
        node_id: NodeId,
    ) -> Self {
        Self::with_tenant_agent_executor(
            runtime,
            bus,
            agent_executor,
            node_id,
            minga_state::types::DEFAULT_TENANT_ID,
        )
    }

    pub fn with_tenant_agent_executor(
        runtime: Arc<dyn Runtime>,
        bus: Arc<dyn EventBus>,
        agent_executor: Arc<dyn AgentExecutor>,
        node_id: NodeId,
        tenant_id: &str,
    ) -> Self {
        let assignments = Assignments::new_for_tenant(bus.clone(), Some(node_id), tenant_id);
        Self::build(
            assignments,
            runtime,
            Some(bus),
            Some(agent_executor),
            node_id,
        )
    }

    fn build(
        assignments: Assignments,
        runtime: Arc<dyn Runtime>,
        bus: Option<Arc<dyn EventBus>>,
        agent_executor: Option<Arc<dyn AgentExecutor>>,
        node_id: NodeId,
    ) -> Self {
        let tenant_id = assignments.tenant_id.clone();
        Self {
            node_id,
            assignments,
            runtime,
            agent_executor,
            bus,
            tenant_id,
            running: Arc::new(Mutex::new(HashMap::new())),
            running_agents: Arc::new(Mutex::new(HashSet::new())),
            log_offsets: Arc::new(Mutex::new(HashMap::new())),
            restart_states: Arc::new(Mutex::new(HashMap::new())),
            start_backoff: Mutex::new(HashMap::new()),
            finished: Arc::new(Mutex::new(HashSet::new())),
            finished_recalled: std::sync::atomic::AtomicBool::new(false),
            task_assignments: Arc::new(Mutex::new(HashMap::new())),
            health: Arc::new(Mutex::new(HashMap::new())),
            unadoptable: Mutex::new(HashMap::new()),
            unknown_passes: Mutex::new(HashMap::new()),
            gave_up_unknown: Mutex::new(HashSet::new()),
            progress: minga_telemetry::SupervisorProgress::new(),
            log_shipper: Arc::new(LogShipper::new(LOG_SHIP_BUFFER_CAPACITY)),
            #[cfg(target_os = "linux")]
            networking: None,
        }
    }

    /// Override the log ship buffer capacity (tests use a small buffer to
    /// exercise the drop-oldest path without enqueueing thousands of chunks).
    pub fn with_log_ship_capacity(mut self, capacity: usize) -> Self {
        self.log_shipper = Arc::new(LogShipper::new(capacity));
        self
    }

    /// Reports each finished pass to `progress`, which backs `/healthz`.
    pub fn with_progress(mut self, progress: minga_telemetry::SupervisorProgress) -> Self {
        self.progress = progress;
        self
    }

    /// Attach node networking (DNS service discovery). The runtime applies
    /// the data plane; the supervisor syncs DNS records and listeners.
    #[cfg(target_os = "linux")]
    pub fn with_networking(mut self, networking: SupervisorNetworking) -> Self {
        self.networking = Some(networking);
        self
    }

    /// Returns the set of task IDs currently running on this node (containers + agents).
    pub async fn running_tasks(&self) -> Vec<TaskId> {
        let mut tasks: Vec<TaskId> = self.running.lock().await.keys().cloned().collect();
        tasks.extend(self.running_agents.lock().await.iter().cloned());
        tasks
    }

    /// Returns the number of containers + agents currently running.
    pub async fn running_count(&self) -> usize {
        self.running.lock().await.len() + self.running_agents.lock().await.len()
    }

    /// Returns the number of agents currently running.
    pub async fn running_agent_count(&self) -> usize {
        self.running_agents.lock().await.len()
    }

    /// Runs one reconciliation pass. Returns the number of actions taken
    /// (containers started + stopped).
    pub async fn reconcile_once(&self) -> Result<usize, SupervisorError> {
        let mut actions = self.assignment_reconcile().await;
        if let Some(bus) = &self.bus {
            self.publish_status(bus).await;
            self.ensure_log_drainer(bus).await;
            self.stream_logs().await;
        }
        self.check_health().await;

        // --- Restart policy: check failed containers, restart if needed -------
        actions += self.check_restarts().await;

        // --- DNS: keep records and listeners in sync with placement ----------
        #[cfg(target_os = "linux")]
        self.sync_networks().await;
        #[cfg(target_os = "linux")]
        self.sync_ingress().await;

        // running_count() already includes agents.
        let running = self.running_count().await;
        minga_telemetry::METRICS
            .tasks_total
            .with_label_values(&["running"])
            .set(running as f64);

        Ok(actions)
    }

    /// Syncs DNS and re-installs bridge firewall rules from one read of the
    /// network assignments.
    #[cfg(target_os = "linux")]
    async fn sync_networks(&self) {
        let Some(net) = &self.networking else {
            return;
        };
        let assignments = match self.assignments.networks(self.node_id).await {
            Ok(assignments) => assignments,
            Err(error) => {
                tracing::warn!(%error, "network sync: cannot read network assignments");
                return;
            }
        };
        self.sync_dns(net, &assignments).await;
        // A firewall reload or flush drops the bridge rules; put them back
        // here, as `sync_ingress` does for ingress (#247).
        let networks: Vec<_> = assignments
            .iter()
            .filter(|assignment| {
                assignment
                    .tasks
                    .iter()
                    .any(|task| task.node_id == self.node_id)
            })
            .filter_map(|assignment| {
                crate::netns::subnet_for(
                    &assignment.network.id,
                    assignment.network.subnet.as_deref(),
                )
                .ok()
                .map(|subnet| (assignment.network.id.clone(), subnet))
            })
            .collect();
        if let Err(error) = net.setup.restore_task_firewall(&networks).await {
            tracing::error!(%error, "network sync: failed to restore bridge firewall rules");
        }
    }

    /// Rebuilds DNS records from network assignment entries and reconciles
    /// listener addresses with the networks' bridge gateways.
    ///
    /// Each network's listener is bound on its own: a gateway whose bridge
    /// does not exist yet (e.g. an image pull failed before
    /// `prepare_network`) fails to bind and is retried on a later pass,
    /// while every other network keeps answering (#244). The server is
    /// restarted only when a served network disappears.
    #[cfg(target_os = "linux")]
    async fn sync_dns(&self, net: &SupervisorNetworking, assignments: &[NetworkAssignment]) {
        let store = build_dns_store(assignments, self.node_id);
        *net.dns_store.write().unwrap() = store;
        let mut binds: Vec<std::net::SocketAddr> = assignments
            .iter()
            .filter(|assignment| {
                assignment
                    .tasks
                    .iter()
                    .any(|task| task.node_id == self.node_id)
            })
            .filter_map(|assignment| {
                net.setup
                    .gateway_for(&assignment.network.id, assignment.network.subnet.as_deref())
            })
            .map(|ip| std::net::SocketAddr::new(std::net::IpAddr::V4(ip), 53))
            .collect();
        binds.sort();
        binds.dedup();

        // The guard must drop before any await: an `if let` scrutinee
        // temporary lives for the whole body.
        let server = net.server.lock().unwrap().take();
        if binds.is_empty() {
            if let Some(server) = server {
                server.shutdown().await;
            }
            return;
        }
        let previous = server
            .as_ref()
            .map(|server| server.local_addrs())
            .unwrap_or_default();
        let server = match server {
            // A server whose listeners all still belong to a served
            // network: only additions are possible, so retry just the
            // gateways that are not bound yet (e.g. a bridge that appeared
            // after an earlier bind failed) and let the working listeners
            // keep serving.
            Some(mut server) if previous.iter().all(|addr| binds.contains(addr)) => {
                let missing: Vec<std::net::SocketAddr> = binds
                    .iter()
                    .copied()
                    .filter(|bind| !previous.contains(bind))
                    .collect();
                if !missing.is_empty() {
                    if let Err(e) = server
                        .listen_on(
                            missing.clone(),
                            net.dns_store.clone(),
                            net.upstream,
                            net.setup.local_only_dns(),
                        )
                        .await
                    {
                        tracing::warn!(error = %e, binds = ?missing, "dns: gateway not bindable yet");
                    }
                }
                server
            }
            // No server yet, or a served network went away: (re)start on the
            // full bind set. `start` keeps every listener whose address
            // binds and skips the rest, so one missing bridge does not take
            // DNS down for the other networks.
            old => {
                if let Some(old) = old {
                    old.shutdown().await;
                }
                match minga_net::DnsServer::start(
                    binds.clone(),
                    net.dns_store.clone(),
                    net.upstream,
                    net.setup.local_only_dns(),
                )
                .await
                {
                    Ok(fresh) => fresh,
                    Err(e) => {
                        tracing::error!(error = %e, binds = ?binds, "dns: no listener could be bound");
                        return;
                    }
                }
            }
        };
        let bound = server.local_addrs();
        if bound != previous {
            tracing::info!(binds = ?bound, "dns: service discovery listening");
        }
        *net.server.lock().unwrap() = Some(server);
    }
    /// Reconciles every node-local ingress frontend with the leader's backend sets.
    #[cfg(target_os = "linux")]
    async fn sync_ingress(&self) {
        let Some(net) = &self.networking else {
            return;
        };
        let assignments = match self.assignments.ingress().await {
            Ok(assignments) => assignments,
            Err(error) => {
                tracing::warn!(%error, "ingress sync: cannot read backend assignments");
                return;
            }
        };
        if let Err(error) = net.setup.setup_ingress(&assignments, self.node_id).await {
            tracing::error!(%error, "ingress sync: failed to apply backend assignments");
        }
    }

    /// Check running containers for failures and restart them according
    /// to their restart policy. Uses exponential backoff: delay * 2^attempts.
    async fn check_restarts(&self) -> usize {
        let mut actions = 0;

        // --- Agents -----------------------------------------------------------
        // Agents live in their own tracking map (they have no container), so
        // they need a separate termination check.
        if let Some(exec) = &self.agent_executor {
            let agents = self.running_agents.lock().await;
            let mut failed_agents: Vec<TaskId> = Vec::new();
            for task_id in agents.iter() {
                match exec.status(task_id).await {
                    Some(AgentStatus::Failed) => failed_agents.push(task_id.clone()),
                    Some(AgentStatus::Completed) => {
                        // A completed agent exited successfully — only
                        // `always` restarts it.
                        failed_agents.push(task_id.clone());
                    }
                    _ => {}
                }
            }
            drop(agents);

            for task_id in failed_agents {
                let completed = exec
                    .status(&task_id)
                    .await
                    .map(|s| matches!(s, AgentStatus::Completed))
                    .unwrap_or(false);

                let (spec, service_id) = match self.task_assignments.lock().await.get(&task_id) {
                    Some(assignment) => (assignment.spec.clone(), assignment.service_id.clone()),
                    None => {
                        let states = self.restart_states.lock().await;
                        match states.get(&task_id) {
                            Some(rs) => (rs.spec.clone(), rs.service_id.clone()),
                            None => continue,
                        }
                    }
                };

                let policy = &spec.restart_policy;
                let should_restart = match policy.condition {
                    RestartCondition::None => false,
                    // A completed agent exited 0 — `on-failure` does not apply.
                    RestartCondition::OnFailure => !completed,
                    RestartCondition::Any => true,
                };

                if !should_restart {
                    tracing::info!(
                        task = %task_id,
                        "agent exited cleanly, restart policy does not apply"
                    );
                    self.finished.lock().await.insert(task_id.clone());
                    self.running_agents.lock().await.remove(&task_id);
                    continue;
                }

                let attempt = {
                    let mut states = self.restart_states.lock().await;
                    let state = states
                        .entry(task_id.clone())
                        .or_insert_with(|| RestartState {
                            attempts: 0,
                            next_retry: std::time::Instant::now(),
                            last_start: std::time::Instant::now(),
                            spec: spec.clone(),
                            service_id: service_id.clone(),
                        });

                    if reset_attempts_past_window(state, policy.window_secs) {
                        tracing::info!(
                            task = %task_id,
                            window_secs = policy.window_secs,
                            "agent ran past its restart window; attempt count reset"
                        );
                    }

                    if let Some(max) = policy.max_attempts {
                        if state.attempts >= max {
                            tracing::warn!(
                                task = %task_id,
                                attempts = state.attempts,
                                max,
                                "agent failed, max restart attempts reached"
                            );
                            states.remove(&task_id);
                            self.finished.lock().await.insert(task_id.clone());
                            self.running_agents.lock().await.remove(&task_id);
                            continue;
                        }
                    }

                    if std::time::Instant::now() < state.next_retry {
                        continue;
                    }

                    state.attempts += 1;
                    state.last_start = std::time::Instant::now();
                    let backoff_secs = policy.delay_secs * (1u64 << (state.attempts - 1).min(10));
                    state.next_retry =
                        std::time::Instant::now() + Duration::from_secs(backoff_secs);
                    state.attempts
                };

                let WorkloadKind::Agent(agent_spec) = &spec.kind else {
                    continue;
                };

                match exec
                    .start(&task_id, &self.tenant_id, &service_id, agent_spec)
                    .await
                {
                    Ok(agent_id) => {
                        minga_telemetry::METRICS
                            .task_restarts_total
                            .with_label_values(&[service_id.as_str()])
                            .inc();
                        tracing::info!(
                            task = %task_id,
                            agent = %agent_id,
                            attempt,
                            "restarted failed agent"
                        );
                        self.running_agents.lock().await.insert(task_id.clone());
                        actions += 1;
                    }
                    Err(e) => {
                        tracing::error!(task = %task_id, error = %e, "failed to restart agent");
                    }
                }
            }
        }

        // --- Containers -------------------------------------------------------
        // Check status of all running containers.
        // An UNKNOWN state is read again next pass; only a run of them counts
        // as a failure.
        let running = self.running.lock().await;
        let mut unknown_passes = self.unknown_passes.lock().await;
        unknown_passes.retain(|task_id, _| running.contains_key(task_id));
        let mut terminated: Vec<(TaskId, String, Termination)> = Vec::new();
        for (task_id, container_id) in running.iter() {
            match self.runtime.state(container_id).await {
                Ok(Some(state)) if state.status == ContainerStatus::Unknown => {
                    let passes = unknown_passes.entry(task_id.clone()).or_insert(0);
                    *passes += 1;
                    if *passes >= UNKNOWN_PASSES_BEFORE_FAILED {
                        unknown_passes.remove(task_id);
                        terminated.push((
                            task_id.clone(),
                            container_id.clone(),
                            Termination::Unknown,
                        ));
                    }
                }
                Ok(Some(state)) if state.status.is_terminated() => {
                    unknown_passes.remove(task_id);
                    terminated.push((task_id.clone(), container_id.clone(), Termination::Exited));
                }
                // The runtime no longer has the task (containerd NotFound):
                // a definite end. Report it as failed and restart per policy
                // instead of leaving it Running forever.
                Ok(None) => {
                    unknown_passes.remove(task_id);
                    terminated.push((task_id.clone(), container_id.clone(), Termination::Gone));
                }
                // A transient read error is not an end; read again next pass.
                Err(_) | Ok(Some(_)) => {
                    unknown_passes.remove(task_id);
                }
            }
        }
        drop(unknown_passes);
        drop(running);

        for (task_id, container_id, cause) in terminated {
            if matches!(cause, Termination::Unknown) {
                self.gave_up_unknown.lock().await.insert(task_id.clone());
            }
            // Remove the terminated container from tracking and clean it up.
            self.running.lock().await.remove(&task_id);
            let last_cursor = self.log_offsets.lock().await.remove(&task_id).unwrap_or(0);
            self.health.lock().await.remove(&task_id);

            // Capture the exit code BEFORE stopping: `stop()` deletes the
            // task, which would discard the exit status we need to decide
            // whether the restart policy applies. A task gone from the
            // runtime has no exit code left to read.
            let exit_code = match cause {
                Termination::Exited => self
                    .runtime
                    .state(&container_id)
                    .await
                    .ok()
                    .flatten()
                    .and_then(|s| s.exit_code),
                Termination::Unknown | Termination::Gone => None,
            };

            // Drain any output written since the last stream_logs pass before
            // calling stop(). stop() calls teardown_logs() which aborts the
            // FIFO reader and drops the ring — without this drain the last
            // lines of a fast-crashing task are silently discarded.
            if let Some(bus) = &self.bus {
                let chunks = self.runtime.logs(&container_id, 0).await;
                let start_cursor = last_cursor;
                let mut cursor = last_cursor;
                for chunk in chunks.iter().filter(|c| c.seq > start_cursor) {
                    let entry = LogEntry {
                        task_id: task_id.clone(),
                        stream: match chunk.stream {
                            crate::runtime::LogStream::Stdout => LogStream::Stdout,
                            crate::runtime::LogStream::Stderr => LogStream::Stderr,
                        },
                        data: chunk.data.clone(),
                        timestamp: now_millis(),
                    };
                    if let Err(e) = bus
                        .publish_tenant_node_log(&self.tenant_id, self.node_id, &task_id, &entry)
                        .await
                    {
                        tracing::warn!(task = %task_id, error = %e, "failed to publish final log entry");
                    }
                    cursor = chunk.seq;
                }
                if cursor > start_cursor {
                    tracing::debug!(
                        task = %task_id,
                        chunks = cursor - start_cursor,
                        "drained final log chunks before teardown"
                    );
                }
            }

            // Best-effort stop to clean up the container. If it already
            // exited, this only removes the task and container records.
            let _ = self.runtime.stop(&container_id).await;

            let assignment = self.task_assignments.lock().await.get(&task_id).cloned();
            let prior_error = match &self.bus {
                Some(bus) => self
                    .read_task_status(bus, &task_id)
                    .await
                    .and_then(|status| status.last_error),
                None => None,
            };
            let failure = match cause {
                Termination::Unknown => Failure {
                    error: failure::STATE_UNKNOWN.to_string(),
                    exit_code: None,
                },
                Termination::Gone => Failure {
                    error: failure::TASK_GONE.to_string(),
                    exit_code: None,
                },
                Termination::Exited => failure::exit(exit_code, prior_error.as_deref()),
            };
            let (spec, service_id) = match assignment {
                Some(assignment) => (assignment.spec, assignment.service_id),
                None => {
                    let states = self.restart_states.lock().await;
                    match states.get(&task_id) {
                        Some(rs) => (rs.spec.clone(), rs.service_id.clone()),
                        None => continue,
                    }
                }
            };

            let policy = &spec.restart_policy;
            if policy.condition == RestartCondition::None {
                tracing::info!(task = %task_id, exit_code = ?exit_code, "task stopped; restart policy is `none`");
                let end = if exit_code == Some(0) {
                    TaskState::Stopped
                } else {
                    TaskState::Failed
                };
                self.finished.lock().await.insert(task_id.clone());
                self.mark_task(&task_id, end, Some(failure)).await;
                continue;
            }

            // `on-failure` only restarts a non-zero exit; `any` restarts
            // regardless of how the task exited.
            let should_restart = match policy.condition {
                RestartCondition::None => false,
                RestartCondition::OnFailure => exit_code.map(|c| c != 0).unwrap_or(true),
                RestartCondition::Any => true,
            };

            if !should_restart {
                tracing::info!(
                    task = %task_id,
                    exit_code = ?exit_code,
                    "task exited cleanly, restart policy does not apply"
                );
                self.finished.lock().await.insert(task_id.clone());
                self.mark_task(&task_id, TaskState::Stopped, Some(failure))
                    .await;
                continue;
            }

            self.record_failure(&task_id, failure, true).await;

            // Determine if we should restart, and compute backoff.
            let (attempt, new_spec, service_id) = {
                let mut states = self.restart_states.lock().await;
                let state = states
                    .entry(task_id.clone())
                    .or_insert_with(|| RestartState {
                        attempts: 0,
                        next_retry: std::time::Instant::now(),
                        last_start: std::time::Instant::now(),
                        spec: spec.clone(),
                        service_id: service_id.clone(),
                    });

                if reset_attempts_past_window(state, policy.window_secs) {
                    tracing::info!(
                        task = %task_id,
                        exit_code = ?exit_code,
                        window_secs = policy.window_secs,
                        "task ran past its restart window; attempt count reset"
                    );
                }

                if let Some(max) = policy.max_attempts {
                    if state.attempts >= max {
                        tracing::warn!(
                            task = %task_id,
                            exit_code = ?exit_code,
                            attempts = state.attempts,
                            max,
                            "task failed, max restart attempts reached"
                        );
                        states.remove(&task_id);
                        drop(states);
                        self.finished.lock().await.insert(task_id.clone());
                        self.mark_task_state(&task_id, TaskState::Failed).await;
                        continue;
                    }
                }

                if std::time::Instant::now() < state.next_retry {
                    continue; // Not yet time to retry.
                }

                state.attempts += 1;
                state.last_start = std::time::Instant::now();
                let attempt = state.attempts;
                let backoff_secs = policy.delay_secs * (1u64 << (attempt - 1).min(10));
                state.next_retry = std::time::Instant::now() + Duration::from_secs(backoff_secs);
                (attempt, state.spec.clone(), state.service_id.clone())
            };

            // Restart the task.
            let networks = self
                .task_assignments
                .lock()
                .await
                .get(&task_id)
                .map(|assignment| assignment.networks.clone())
                .unwrap_or_default();
            match &new_spec.kind {
                WorkloadKind::Container => match self
                    .runtime
                    .start_assigned(&task_id, &new_spec, &networks)
                    .await
                {
                    Ok(new_container_id) => {
                        self.gave_up_unknown.lock().await.remove(&task_id);
                        minga_telemetry::METRICS
                            .task_restarts_total
                            .with_label_values(&[service_id.as_str()])
                            .inc();
                        tracing::info!(
                            task = %task_id,
                            container = %new_container_id,
                            exit_code = ?exit_code,
                            attempt,
                            "restarted failed container"
                        );
                        self.running
                            .lock()
                            .await
                            .insert(task_id.clone(), new_container_id);
                        self.container_started(&task_id, &new_spec).await;
                        actions += 1;
                    }
                    Err(e) => {
                        tracing::error!(
                            task = %task_id,
                            error = %e,
                            "failed to restart container"
                        );
                        let failure =
                            failure::start_error(&e, &failure::registry_secrets(&new_spec.image));
                        self.record_failure(&task_id, failure, false).await;
                    }
                },
                WorkloadKind::Agent(agent_spec) => {
                    let Some(exec) = &self.agent_executor else {
                        tracing::error!(
                            task = %task_id,
                            "agent task failed but no agent executor configured"
                        );
                        continue;
                    };
                    match exec
                        .start(&task_id, &self.tenant_id, &service_id, agent_spec)
                        .await
                    {
                        Ok(agent_id) => {
                            minga_telemetry::METRICS
                                .task_restarts_total
                                .with_label_values(&[service_id.as_str()])
                                .inc();
                            tracing::info!(
                                task = %task_id,
                                agent = %agent_id,
                                attempt,
                                "restarted failed agent"
                            );
                            self.running_agents.lock().await.insert(task_id.clone());
                            actions += 1;
                        }
                        Err(e) => {
                            tracing::error!(
                                task = %task_id,
                                error = %e,
                                "failed to restart agent"
                            );
                        }
                    }
                }
            }
        }

        actions
    }

    /// Ensure the background log-shipping task is running (spawned once per
    /// supervisor). The task drains the bounded buffer to the bus, so the
    /// reconcile pass itself never waits on a JetStream ack (#276).
    async fn ensure_log_drainer(&self, bus: &Arc<dyn EventBus>) {
        let shipper = self.log_shipper.clone();
        let bus = bus.clone();
        let tenant_id = self.tenant_id.clone();
        let node_id = self.node_id;
        self.log_shipper
            .spawned
            .get_or_init(move || {
                let shipper = shipper.clone();
                let bus = bus.clone();
                let tenant_id = tenant_id.clone();
                async move {
                    tokio::spawn(async move {
                        loop {
                            // Drain whatever is queued, then wait for the next
                            // enqueue. `notify_one` stores a permit when no
                            // one is waiting, so an enqueue that happens
                            // during the drain is not missed.
                            shipper.drain(&bus, &tenant_id, node_id).await;
                            shipper.notify.notified().await;
                        }
                    });
                }
            })
            .await;
    }

    /// Drain every queued log chunk to the bus inline. Production ships from
    /// the background task; tests call this after `reconcile_once` to make
    /// the async shipper deterministic.
    #[cfg(test)]
    async fn flush_logs(&self) {
        if let Some(bus) = &self.bus {
            self.log_shipper
                .drain(bus, &self.tenant_id, self.node_id)
                .await;
        }
    }

    /// Collect log output from running containers and agents into the ship
    /// buffer. Uses per-task sequence cursors so evicted ring chunks do not
    /// stall shipping (AC1) and gaps are counted and logged exactly once
    /// (AC2). Publishing happens in the background task, never here (#276).
    async fn stream_logs(&self) {
        // --- Container logs ---
        let running = self.running.lock().await;
        for (task_id, container_id) in running.iter() {
            let chunks = self.runtime.logs(container_id, 0).await;
            let mut offsets = self.log_offsets.lock().await;
            let cursor = offsets.entry(task_id.clone()).or_insert(0);

            // Detect dropped chunks: if the first surviving chunk has seq >
            // cursor + 1, some chunks were evicted before we published them.
            // Log the gap exactly once (not once per chunk) and advance past it.
            //
            // The original guard `*cursor > 0` suppressed the warning when
            // cursor == 0, missing gaps on the very first reconcile of an
            // already-overflowed ring.  The correct condition is: a gap exists
            // when the first surviving chunk is above the next expected seq —
            // i.e. `first.seq > cursor + 1`.  For cursor == 0 that means
            // first.seq > 1, which correctly stays silent for a fresh ring
            // whose first-ever chunk carries seq 1 (nothing evicted).
            if let Some(first) = chunks.first() {
                if first.seq > *cursor + 1 {
                    let dropped = first.seq - *cursor - 1;
                    tracing::warn!(
                        task = %task_id,
                        dropped,
                        last_published_seq = *cursor,
                        first_available_seq = first.seq,
                        "log ring evicted chunks before they were published; gap counted"
                    );
                }
            }

            let start_cursor = *cursor;
            for chunk in chunks.iter().filter(|c| c.seq > start_cursor) {
                let entry = LogEntry {
                    task_id: task_id.clone(),
                    stream: match chunk.stream {
                        crate::runtime::LogStream::Stdout => LogStream::Stdout,
                        crate::runtime::LogStream::Stderr => LogStream::Stderr,
                    },
                    data: chunk.data.clone(),
                    timestamp: now_millis(),
                };
                self.log_shipper.enqueue(entry).await;
                *cursor = chunk.seq;
            }
        }
        drop(running);

        // --- Agent logs (publish result when agent completes) ---
        let agents = self.running_agents.lock().await;
        for task_id in agents.iter() {
            if let Some(exec) = &self.agent_executor {
                let status = exec.status(task_id).await;
                if matches!(
                    status,
                    Some(AgentStatus::Completed) | Some(AgentStatus::Failed)
                ) {
                    let mut offsets = self.log_offsets.lock().await;
                    let offset = offsets.entry(task_id.clone()).or_insert(0);
                    if *offset == 0 {
                        // First time seeing this agent complete — publish the result.
                        if let Some(result) = exec.result(task_id).await {
                            let stream = if matches!(status, Some(AgentStatus::Failed)) {
                                LogStream::Stderr
                            } else {
                                LogStream::Stdout
                            };
                            let data = if !result.stdout.is_empty() {
                                result.stdout.into_bytes()
                            } else if !result.stderr.is_empty() {
                                result.stderr.into_bytes()
                            } else {
                                format!(
                                    "agent completed: fuel={}, duration={}ms, exit_code={}\n",
                                    result.fuel_used,
                                    result.duration.as_millis(),
                                    result.exit_code
                                )
                                .into_bytes()
                            };
                            let entry = LogEntry {
                                task_id: task_id.clone(),
                                stream,
                                data,
                                timestamp: now_millis(),
                            };
                            self.log_shipper.enqueue(entry).await;
                        }
                        *offset = 1; // Mark as published
                    }
                }
            }
        }
    }

    /// Writes a lifecycle transition to the status KV, not the Raft task record.
    async fn mark_task_state(&self, task_id: &TaskId, state: TaskState) {
        let Some(bus) = &self.bus else {
            return;
        };
        let state = match state {
            TaskState::Pending | TaskState::Assigned | TaskState::Starting => {
                TaskActualState::Starting
            }
            TaskState::Running => TaskActualState::Running,
            TaskState::Stopping | TaskState::Stopped => TaskActualState::Stopped,
            TaskState::Failed => TaskActualState::Failed,
        };
        self.update_task_status(
            bus,
            task_id,
            TaskStatusUpdate {
                state: Some(state),
                ..Default::default()
            },
        )
        .await;
    }

    async fn read_task_status(
        &self,
        bus: &Arc<dyn EventBus>,
        task_id: &TaskId,
    ) -> Option<TaskStatusReport> {
        self.try_read_task_status(bus, task_id)
            .await
            .unwrap_or_else(|error| {
                tracing::warn!(task = %task_id, error = %error, "cannot read task status");
                None
            })
    }

    /// The last report of this node for `task_id`; `Err` only when the bus
    /// could not be read, which is not the same as no report.
    async fn try_read_task_status(
        &self,
        bus: &Arc<dyn EventBus>,
        task_id: &TaskId,
    ) -> minga_bus::Result<Option<TaskStatusReport>> {
        let key = subjects::kv_node_task_status(self.node_id, task_id);
        let Some(bytes) = bus.get_tenant_status(&self.tenant_id, &key).await? else {
            return Ok(None);
        };
        Ok(match TaskStatusReport::from_bytes(&bytes) {
            Ok(report) => (report.node_id == self.node_id).then_some(report),
            Err(error) => {
                tracing::warn!(task = %task_id, error = %error, "cannot decode task status");
                None
            }
        })
    }

    /// Marks the tasks an earlier process saw finish, so that a one-time task
    /// does not run again (#413). Returns the tasks whose report could not be
    /// read: they must not start yet.
    ///
    /// Done once per process. A report outlives its assignment, so reading it
    /// later would also stop a task that was removed and deployed again.
    async fn recall_finished(
        &self,
        current: &HashMap<TaskId, TaskAssignment>,
        tracked: impl Fn(&TaskId) -> bool,
    ) -> HashSet<TaskId> {
        use std::sync::atomic::Ordering;
        let mut unread = HashSet::new();
        let Some(bus) = &self.bus else {
            return unread;
        };
        if self.finished_recalled.load(Ordering::Relaxed) {
            return unread;
        }
        for (task_id, assignment) in current {
            let condition = &assignment.spec.restart_policy.condition;
            if *condition == RestartCondition::Any || tracked(task_id) {
                continue;
            }
            match self.try_read_task_status(bus, task_id).await {
                Ok(Some(report)) if report_is_final(&report, condition) => {
                    tracing::info!(task = %task_id, exit_code = ?report.last_exit_code, "task finished before this start; not running it again");
                    self.finished.lock().await.insert(task_id.clone());
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(task = %task_id, %error, "cannot read the task's last report; not starting it yet");
                    unread.insert(task_id.clone());
                }
            }
        }
        if unread.is_empty() {
            self.finished_recalled.store(true, Ordering::Relaxed);
        }
        unread
    }

    /// Records tasks that exited while no supervisor ran. Cleanup deletes
    /// their containers, and with them the exit code. A container lost in a
    /// reboot has no exit code: its task was interrupted and starts again.
    async fn record_exits_while_away(&self) {
        let assignments = match self.assignments.list().await {
            Ok(assignments) => assignments,
            Err(error) => {
                tracing::warn!(node = self.node_id, %error, "cannot read assignments; a task that finished while Minga was down may run again");
                return;
            }
        };
        for container in self.runtime.list().await {
            let Some(assignment) = assignments.iter().find(|assignment| {
                container.status.is_terminated() && assignment.task_id == container.task_id
            }) else {
                continue;
            };
            let Ok(Some(state)) = self.runtime.state(&container.id).await else {
                continue;
            };
            let Some(code) = state.exit_code.filter(|_| state.status.is_terminated()) else {
                continue;
            };
            let end = match (&assignment.spec.restart_policy.condition, code) {
                (RestartCondition::None | RestartCondition::OnFailure, 0) => TaskState::Stopped,
                (RestartCondition::None, _) => TaskState::Failed,
                _ => continue,
            };
            self.finished.lock().await.insert(container.task_id.clone());
            self.mark_task(
                &container.task_id,
                end,
                Some(failure::exit(Some(code), None)),
            )
            .await;
        }
    }

    async fn update_task_status(
        &self,
        bus: &Arc<dyn EventBus>,
        task_id: &TaskId,
        update: TaskStatusUpdate,
    ) {
        let key = subjects::kv_node_task_status(self.node_id, task_id);
        let current = match bus.get_tenant_status(&self.tenant_id, &key).await {
            Ok(Some(bytes)) => match TaskStatusReport::from_bytes(&bytes) {
                Ok(report) if report.node_id == self.node_id => Some(report),
                Ok(_) => None,
                Err(error) => {
                    tracing::warn!(task = %task_id, error = %error, "cannot decode task status");
                    return;
                }
            },
            Ok(None) => None,
            Err(error) => {
                tracing::warn!(task = %task_id, error = %error, "cannot read task status");
                return;
            }
        };
        let (mut report, mut changed) = match current {
            Some(report) => (report, false),
            None => (
                TaskStatusReport {
                    task_id: task_id.clone(),
                    node_id: self.node_id,
                    state: if update.failure.is_some() {
                        TaskActualState::Failed
                    } else {
                        TaskActualState::Starting
                    },
                    container_id: None,
                    observed_at: now_millis(),
                    restarts: 0,
                    last_error: None,
                    last_exit_code: None,
                    running_since_unix: None,
                },
                true,
            ),
        };
        let previous_state = report.state;
        if let Some(state) = update.state {
            changed |= report.state != state;
            report.state = state;
            if state == TaskActualState::Running && previous_state != TaskActualState::Running {
                report.running_since_unix = Some(unix_now());
                changed = true;
            } else if state != TaskActualState::Running {
                changed |= report.running_since_unix.take().is_some();
            }
        }
        if let Some(container_id) = update.container_id {
            if report.container_id.as_ref() != Some(&container_id) {
                report.container_id = Some(container_id);
                changed = true;
            }
        }
        if let Some(failure) = update.failure.as_ref() {
            if report.last_error.as_ref() != Some(&failure.error)
                || report.last_exit_code != failure.exit_code
            {
                report.last_error = Some(failure.error.clone());
                report.last_exit_code = failure.exit_code;
                changed = true;
            }
        }
        if update.restart {
            report.state = TaskActualState::Starting;
            report.running_since_unix = None;
            report.restarts = report.restarts.saturating_add(1);
            changed = true;
        }
        if update.clear_failure && (report.last_error.is_some() || report.last_exit_code.is_some())
        {
            report.last_error = None;
            report.last_exit_code = None;
            changed = true;
        }
        if !changed && !update.refresh {
            return;
        }
        report.observed_at = now_millis();
        match report.to_bytes() {
            Ok(bytes) => {
                if let Err(error) = bus.put_tenant_status(&self.tenant_id, &key, &bytes).await {
                    tracing::warn!(task = %task_id, error = %error, "failed to publish task status");
                }
            }
            Err(error) => {
                tracing::warn!(task = %task_id, error = %error, "failed to serialize task status");
            }
        }
    }

    /// Records a lifecycle transition and optional failure detail in MINGA_STATUS.
    async fn mark_task(&self, task_id: &TaskId, state: TaskState, failure: Option<Failure>) {
        let Some(bus) = &self.bus else {
            return;
        };
        let state = match state {
            TaskState::Pending | TaskState::Assigned | TaskState::Starting => {
                TaskActualState::Starting
            }
            TaskState::Running => TaskActualState::Running,
            TaskState::Stopping | TaskState::Stopped => TaskActualState::Stopped,
            TaskState::Failed => TaskActualState::Failed,
        };
        self.update_task_status(
            bus,
            task_id,
            TaskStatusUpdate {
                state: Some(state),
                failure,
                ..Default::default()
            },
        )
        .await;
    }

    /// Records a container that just started. With a healthcheck, the task
    /// stays `Starting` until its first probe passes.
    async fn container_started(&self, task_id: &TaskId, spec: &TaskSpec) {
        match spec.healthcheck.as_ref().filter(|c| health::is_enforced(c)) {
            Some(check) => {
                let health = Health::new(check, std::time::Instant::now());
                self.health.lock().await.insert(task_id.clone(), health);
                self.mark_task_state(task_id, TaskState::Starting).await;
            }
            None => self.mark_task_state(task_id, TaskState::Running).await,
        }
    }

    /// Records a failure and optional retry count in MINGA_STATUS only.
    async fn record_failure(&self, task_id: &TaskId, failure: Failure, restart: bool) {
        let Some(bus) = &self.bus else {
            return;
        };
        self.update_task_status(
            bus,
            task_id,
            TaskStatusUpdate {
                failure: Some(failure),
                restart,
                ..Default::default()
            },
        )
        .await;
    }

    /// Starts due probes and acts on finished ones. Probes run in their
    /// own tasks: one can take as long as its timeout.
    async fn check_health(&self) {
        let running = self.running.lock().await.clone();
        let now = std::time::Instant::now();
        let mut healthy = Vec::new();
        let mut unhealthy = Vec::new();
        {
            let mut states = self.health.lock().await;
            states.retain(|task_id, _| running.contains_key(task_id));
            for (task_id, state) in states.iter_mut() {
                if state.take_newly_healthy() {
                    healthy.push(task_id.clone());
                }
                if state.is_unhealthy() {
                    unhealthy.push(task_id.clone());
                } else if state.begin_probe(now) {
                    let runtime = self.runtime.clone();
                    let health = self.health.clone();
                    let task_id = task_id.clone();
                    let container_id = running[&task_id].clone();
                    let (args, timeout) = (state.args.clone(), state.timeout);
                    tokio::spawn(async move {
                        let result = runtime.exec(&container_id, &args, timeout).await;
                        if let Some(state) = health.lock().await.get_mut(&task_id) {
                            state.record(matches!(result, Ok(0)), std::time::Instant::now());
                        }
                    });
                }
            }
            for task_id in &unhealthy {
                states.remove(task_id);
            }
        }

        for task_id in healthy {
            self.mark_task_state(&task_id, TaskState::Running).await;
        }
        for task_id in unhealthy {
            tracing::warn!(task = %task_id, "healthcheck failed, killing container");
            match self.runtime.kill(&running[&task_id]).await {
                Ok(()) => {
                    let failure = Failure {
                        error: failure::HEALTHCHECK_KILL.into(),
                        exit_code: None,
                    };
                    self.record_failure(&task_id, failure, false).await;
                }
                Err(e) => {
                    tracing::error!(task = %task_id, error = %e, "failed to kill unhealthy container")
                }
            }
        }
    }

    /// Refreshes current task status in MINGA_STATUS.
    async fn publish_status(&self, bus: &Arc<dyn EventBus>) {
        let running = self.running.lock().await;
        for (task_id, container_id) in running.iter() {
            let state = {
                let health = self.health.lock().await;
                if health
                    .get(task_id)
                    .is_some_and(|health| !health.is_healthy())
                {
                    TaskActualState::Starting
                } else {
                    TaskActualState::Running
                }
            };
            self.update_task_status(
                bus,
                task_id,
                TaskStatusUpdate {
                    state: Some(state),
                    container_id: Some(container_id.clone()),
                    refresh: true,
                    ..Default::default()
                },
            )
            .await;
        }
        drop(running);

        let agents = self.running_agents.lock().await;
        for task_id in agents.iter() {
            let state = if let Some(exec) = &self.agent_executor {
                match exec.status(task_id).await {
                    Some(AgentStatus::Completed) => TaskActualState::Stopped,
                    Some(AgentStatus::Failed) => TaskActualState::Failed,
                    _ => TaskActualState::Running,
                }
            } else {
                TaskActualState::Running
            };
            self.update_task_status(
                bus,
                task_id,
                TaskStatusUpdate {
                    state: Some(state),
                    refresh: true,
                    ..Default::default()
                },
            )
            .await;
        }
    }

    /// Reconciles against the node's assignment KV prefix. A failed read is
    /// not an empty desired set: preserve all tracked and runtime tasks.
    async fn assignment_reconcile(&self) -> usize {
        let assignments = match self.assignments.list().await {
            Ok(assignments) => assignments,
            Err(error) => {
                tracing::warn!(node = self.node_id, %error, "cannot read assignments; preserving running tasks");
                return 0;
            }
        };
        let current: HashMap<TaskId, TaskAssignment> = assignments
            .into_iter()
            .map(|assignment| (assignment.task_id.clone(), assignment))
            .collect();
        *self.task_assignments.lock().await = current.clone();
        self.finished
            .lock()
            .await
            .retain(|task_id| current.contains_key(task_id));
        if let Some(bus) = &self.bus {
            let now = unix_now();
            for task_id in current.keys() {
                let Some(status) = self.read_task_status(bus, task_id).await else {
                    continue;
                };
                let settled = status.state == TaskActualState::Running
                    && status
                        .running_since_unix
                        .is_some_and(|since| since + failure::CLEAR_AFTER_SECS <= now);
                if settled && status.last_error.is_some() {
                    self.update_task_status(
                        bus,
                        task_id,
                        TaskStatusUpdate {
                            clear_failure: true,
                            ..Default::default()
                        },
                    )
                    .await;
                }
            }
        }
        let desired: HashSet<TaskId> = current.keys().cloned().collect();
        let mut start_backoff = self.start_backoff.lock().await;
        start_backoff.retain(|task_id, _| current.contains_key(task_id));
        // A task that is no longer desired keeps no restart state (#257).
        self.restart_states
            .lock()
            .await
            .retain(|task_id, _| current.contains_key(task_id));
        let backing_off: HashSet<TaskId> = {
            let now = std::time::Instant::now();
            let restarts = self.restart_states.lock().await;
            restarts
                .iter()
                .map(|(id, state)| (id, state.next_retry))
                .chain(start_backoff.iter().map(|(id, b)| (id, b.next_retry)))
                .filter(|(_, next_retry)| now < *next_retry)
                .map(|(id, _)| id.clone())
                .collect()
        };
        let mut actions = 0;
        let mut gave_up_unknown = self.gave_up_unknown.lock().await;
        gave_up_unknown.retain(|task_id| current.contains_key(task_id));
        let mut running = self.running.lock().await;
        let mut agents = self.running_agents.lock().await;
        if running.is_empty() && agents.is_empty() {
            for container in self.runtime.list().await {
                let replace = current
                    .get(&container.task_id)
                    .is_some_and(|assignment| self.must_replace(&assignment.spec));
                let given_up = container.status == ContainerStatus::Unknown
                    && gave_up_unknown.contains(&container.task_id);
                if desired.contains(&container.task_id)
                    && !container.status.is_terminated()
                    && !replace
                    && !given_up
                {
                    running.insert(container.task_id, container.id);
                } else if self.runtime.stop(&container.id).await.is_ok() {
                    actions += 1;
                    minga_telemetry::METRICS.task_stops_total.inc();
                }
            }
        }
        // A container this process did not start and must not adopt (startup
        // recovery may have missed it, or its stop failed) is stopped before a
        // fresh one starts; if the stop fails or the inventory is unknown,
        // retry next pass instead of starting.
        let mut unadoptable = self.unadoptable.lock().await;
        let mut blocked: HashSet<TaskId> = HashSet::new();
        let unstarted: Vec<&TaskAssignment> = current
            .values()
            .filter(|assignment| {
                !running.contains_key(&assignment.task_id)
                    && !agents.contains(&assignment.task_id)
                    && self.must_replace(&assignment.spec)
            })
            .collect();
        if !unadoptable.is_empty() || !unstarted.is_empty() {
            match self.runtime.try_list().await {
                Err(error) => {
                    tracing::warn!(%error, "container inventory unavailable; not starting tasks that may have a stale container this pass");
                    blocked.extend(
                        unstarted
                            .iter()
                            .filter(|assignment| {
                                matches!(assignment.spec.kind, WorkloadKind::Container)
                            })
                            .map(|assignment| assignment.task_id.clone()),
                    );
                }
                Ok(containers) => {
                    // A tracked container missing from the inventory is gone.
                    unadoptable.retain(|id, _| containers.iter().any(|c| &c.id == id));
                    for container in containers {
                        let tracked = unadoptable.contains_key(&container.id);
                        let assignment = current.get(&container.task_id);
                        let replace = assignment
                            .is_some_and(|assignment| self.must_replace(&assignment.spec));
                        if !tracked && (!replace || running.contains_key(&container.task_id)) {
                            continue;
                        }
                        if let Some(assignment) = assignment {
                            self.record_refused_mounts(&container.task_id, &assignment.spec)
                                .await;
                        }
                        if self.runtime.stop(&container.id).await.is_ok() {
                            unadoptable.remove(&container.id);
                            actions += 1;
                            minga_telemetry::METRICS.task_stops_total.inc();
                        } else {
                            tracing::warn!(task = %container.task_id, container = %container.id, "cannot stop a stale container; retrying next pass");
                            unadoptable.insert(container.id, container.task_id);
                        }
                    }
                }
            }
        }
        blocked.extend(unadoptable.values().cloned());
        drop(unadoptable);
        blocked.extend(
            self.recall_finished(&current, |id| {
                running.contains_key(id) || agents.contains(id)
            })
            .await,
        );
        for assignment in current.values() {
            let task_id = &assignment.task_id;
            if self.finished.lock().await.contains(task_id) {
                continue;
            }
            if running.contains_key(task_id)
                || agents.contains(task_id)
                || backing_off.contains(task_id)
                || blocked.contains(task_id)
            {
                continue;
            }
            match &assignment.spec.kind {
                WorkloadKind::Container => {
                    match self
                        .runtime
                        .start_assigned(task_id, &assignment.spec, &assignment.networks)
                        .await
                    {
                        Ok(container_id) => {
                            start_backoff.remove(task_id);
                            gave_up_unknown.remove(task_id);
                            minga_telemetry::METRICS.task_starts_total.inc();
                            running.insert(task_id.clone(), container_id.clone());
                            actions += 1;
                            self.container_started(task_id, &assignment.spec).await;
                        }
                        Err(error) => {
                            back_off_start(&mut start_backoff, task_id);
                            self.record_failure(
                                task_id,
                                failure::start_error(
                                    &error,
                                    &failure::registry_secrets(&assignment.spec.image),
                                ),
                                true,
                            )
                            .await;
                        }
                    }
                }
                WorkloadKind::Agent(agent_spec) => {
                    let Some(exec) = &self.agent_executor else {
                        tracing::error!(task = %task_id, "agent assignment without agent executor");
                        continue;
                    };
                    match exec
                        .start(task_id, &self.tenant_id, &assignment.service_id, agent_spec)
                        .await
                    {
                        Ok(_) => {
                            start_backoff.remove(task_id);
                            minga_telemetry::METRICS.task_starts_total.inc();
                            agents.insert(task_id.clone());
                            actions += 1;
                            self.mark_task_state(task_id, TaskState::Running).await;
                        }
                        Err(error) => {
                            back_off_start(&mut start_backoff, task_id);
                            self.record_failure(task_id, failure::start_error(&error, &[]), false)
                                .await
                        }
                    }
                }
            }
        }
        let removed: Vec<TaskId> = running
            .keys()
            .chain(agents.iter())
            .filter(|task_id| !desired.contains(*task_id))
            .cloned()
            .collect();
        for task_id in removed {
            self.log_offsets.lock().await.remove(&task_id);
            if let Some(container) = running.get(&task_id).cloned() {
                if self.runtime.stop(&container).await.is_ok() {
                    running.remove(&task_id);
                    actions += 1;
                    minga_telemetry::METRICS.task_stops_total.inc();
                }
            } else if agents.contains(&task_id) {
                if let Some(exec) = &self.agent_executor {
                    if exec.stop(&task_id).await.is_err() {
                        continue;
                    }
                }
                agents.remove(&task_id);
                actions += 1;
                minga_telemetry::METRICS.task_stops_total.inc();
            }
        }
        actions
    }

    /// Whether a container this process did not start must be stopped instead
    /// of adopted: its egress token died with the previous process, or this
    /// node refuses its mounts.
    fn must_replace(&self, spec: &TaskSpec) -> bool {
        spec.uses_egress_proxy() || self.runtime.check_mounts(spec).is_err()
    }

    /// Puts why the node refuses `spec`'s mounts, if it does, on the
    /// status of a task whose container is being stopped for it.
    async fn record_refused_mounts(&self, task_id: &TaskId, spec: &TaskSpec) {
        if let Err(error) = self.runtime.check_mounts(spec) {
            tracing::warn!(task = %task_id, %error, "stopping a container whose mount is refused");
            let failure = failure::start_error(&error, &[]);
            self.mark_task(task_id, TaskState::Failed, Some(failure))
                .await;
        }
    }

    /// Adopt existing containers present in a successful assignment snapshot;
    /// without that snapshot leave every container untouched.
    async fn recover_running_containers(&self) -> usize {
        let assignments = match self.assignments.list().await {
            Ok(assignments) => assignments,
            Err(error) => {
                tracing::warn!(node = self.node_id, %error, "cannot read assignments for startup recovery");
                return 0;
            }
        };
        let assigned: HashMap<TaskId, TaskAssignment> = assignments
            .into_iter()
            .map(|assignment| (assignment.task_id.clone(), assignment))
            .collect();
        *self.task_assignments.lock().await = assigned.clone();
        let containers = self.runtime.list().await;
        let mut stopped = 0;
        for container in containers {
            if let Some(assignment) = assigned.get(&container.task_id) {
                let replace = self.must_replace(&assignment.spec);
                if !container.status.is_terminated() && !replace {
                    tracing::info!(task = %container.task_id, container = %container.id, "adopted running container");
                    // Re-open log FIFOs so output written after the restart
                    // reaches the retained log stream (AC3).
                    self.runtime.open_log_fifos(&container.id).await;
                    self.running
                        .lock()
                        .await
                        .insert(container.task_id, container.id);
                } else {
                    self.record_refused_mounts(&container.task_id, &assignment.spec)
                        .await;
                    if self.runtime.stop(&container.id).await.is_ok() {
                        // Reconcile will start its current assignment after cleanup.
                        stopped += 1;
                        minga_telemetry::METRICS.task_stops_total.inc();
                    } else if replace {
                        self.unadoptable
                            .lock()
                            .await
                            .insert(container.id, container.task_id);
                    }
                }
                continue;
            }
            if self.runtime.stop(&container.id).await.is_ok() {
                stopped += 1;
                minga_telemetry::METRICS.task_stops_total.inc();
            }
        }
        stopped
    }

    /// Startup reconciliation with what a previous run left behind.
    async fn clean_up_after_restart(&self) {
        self.record_exits_while_away().await;
        // Kill and delete any STOPPED or orphan tasks. Uses list_tasks (not
        // list_containers) so it also catches tasks whose container entry is
        // already gone.
        self.runtime.purge_stopped_tasks().await;
        self.recover_running_containers().await;
    }

    /// Runs the supervisor loop forever, sleeping `interval` between passes.
    pub async fn run(self, interval: Duration) -> ! {
        tracing::info!(node = self.node_id, ?interval, "supervisor loop starting");
        loop {
            match self.runtime.prepare_startup().await {
                Ok(()) => break,
                Err(error) => {
                    tracing::error!(
                        %error,
                        "runtime startup safeguards failed; retrying before task cleanup"
                    );
                    tokio::time::sleep(interval).await;
                }
            }
        }
        self.clean_up_after_restart().await;
        loop {
            match self.reconcile_once().await {
                Ok(0) => {
                    tracing::trace!(node = self.node_id, "supervisor: no changes");
                }
                Ok(n) => {
                    tracing::debug!(
                        node = self.node_id,
                        actions = n,
                        "supervisor: applied changes"
                    );
                }
                Err(e) => {
                    tracing::error!(node = self.node_id, error = %e, "supervisor pass failed");
                }
            }
            self.progress.pass_finished();
            tokio::time::sleep(interval).await;
        }
    }
}

fn now_millis() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod assignment_tests {
    use super::*;
    use crate::runtime::MockRuntime;
    use minga_bus::MemoryBus;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing_subscriber::layer::{Context, SubscriberExt as _};

    /// A minimal tracing `Layer` that counts WARN events whose message
    /// contains `target`.  Used in `seq_gap_is_not_republished_ac2` to prove
    /// the gap-warn fires exactly once per gap rather than once per chunk or
    /// zero times.
    struct WarnCounter {
        count: Arc<AtomicUsize>,
        target: &'static str,
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for WarnCounter {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
            if *event.metadata().level() != tracing::Level::WARN {
                return;
            }
            struct Msg(String);
            impl tracing::field::Visit for Msg {
                fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
                    if f.name() == "message" {
                        self.0 = v.to_owned();
                    }
                }
                fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                    if f.name() == "message" {
                        self.0 = format!("{v:?}");
                    }
                }
            }
            let mut msg = Msg(String::new());
            event.record(&mut msg);
            if msg.0.contains(self.target) {
                self.count.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    fn assignment(task_id: &str) -> TaskAssignment {
        assignment_on(task_id, 7)
    }

    fn assignment_on(task_id: &str, node_id: NodeId) -> TaskAssignment {
        TaskAssignment {
            task_id: task_id.to_string(),
            node_id,
            service_id: "stack.service".to_string(),
            service_name: "service".to_string(),
            stack: "stack".to_string(),
            spec: TaskSpec {
                image: "nginx:latest".to_string(),
                ..Default::default()
            },
            networks: Vec::new(),
        }
    }

    async fn write_assignment(bus: &MemoryBus, assignment: &TaskAssignment) {
        let bytes = minga_state::codec::encode_wire(assignment).unwrap();
        bus.put_assignment(
            &subjects::kv_assignment_task(
                minga_state::types::DEFAULT_TENANT_ID,
                assignment.node_id,
                &assignment.task_id,
            ),
            &bytes,
        )
        .await
        .unwrap();
    }

    async fn setup(node_id: NodeId) -> (Supervisor, Arc<MockRuntime>, Arc<MemoryBus>) {
        let runtime = Arc::new(MockRuntime::new());
        let bus = MemoryBus::new();
        let supervisor = Supervisor::with_bus(runtime.clone(), bus.clone(), node_id);
        (supervisor, runtime, bus)
    }
    async fn actual_status(bus: &MemoryBus, node_id: NodeId, task_id: &str) -> TaskStatusReport {
        let bytes = bus
            .get_tenant_status(
                minga_state::types::DEFAULT_TENANT_ID,
                &subjects::kv_node_task_status(node_id, task_id),
            )
            .await
            .unwrap()
            .unwrap();
        TaskStatusReport::from_bytes(&bytes).unwrap()
    }
    fn agent_assignment(task_id: &str) -> TaskAssignment {
        let mut assignment = assignment(task_id);
        assignment.spec.kind = WorkloadKind::Agent(Box::new(minga_state::types::AgentSpec {
            module_ref: "./agent.wasm".to_string(),
            ..Default::default()
        }));
        assignment
    }
    async fn setup_with_agent(
        node_id: NodeId,
    ) -> (
        Supervisor,
        Arc<MockRuntime>,
        Arc<crate::agent::MockAgentExecutor>,
        Arc<MemoryBus>,
    ) {
        let runtime = Arc::new(MockRuntime::new());
        let executor = Arc::new(crate::agent::MockAgentExecutor::new());
        let bus = MemoryBus::new();
        let supervisor = Supervisor::with_agent_executor(
            runtime.clone(),
            bus.clone(),
            executor.clone(),
            node_id,
        );
        (supervisor, runtime, executor, bus)
    }

    struct ToggleBus {
        inner: Arc<MemoryBus>,
        assignments_offline: std::sync::atomic::AtomicBool,
        status_offline: std::sync::atomic::AtomicBool,
    }

    #[async_trait::async_trait]
    impl EventBus for ToggleBus {
        async fn publish_event(&self, subject: &str, payload: &[u8]) -> minga_bus::Result<()> {
            self.inner.publish_event(subject, payload).await
        }

        async fn subscribe_events(
            &self,
            patterns: &[&str],
        ) -> minga_bus::Result<minga_bus::EventStream> {
            self.inner.subscribe_events(patterns).await
        }
        async fn subscribe_tenant_events(
            &self,
            tenant_id: &str,
        ) -> minga_bus::Result<minga_bus::EventStream> {
            self.inner.subscribe_tenant_events(tenant_id).await
        }
        async fn tenant_event_history(
            &self,
            tenant_id: &str,
            limit: usize,
        ) -> minga_bus::Result<Vec<minga_bus::BusEvent>> {
            self.inner.tenant_event_history(tenant_id, limit).await
        }
        async fn configure_tenant_quota(
            &self,
            tenant_id: &str,
            quotas: &minga_state::types::TenantQuotas,
        ) -> minga_bus::Result<()> {
            self.inner.configure_tenant_quota(tenant_id, quotas).await
        }
        async fn append_audit(&self, record: minga_bus::AuditRecord) -> minga_bus::Result<()> {
            self.inner.append_audit(record).await
        }

        async fn list_audit(
            &self,
            tenant_id: &str,
            limit: usize,
        ) -> minga_bus::Result<Vec<minga_bus::AuditRecord>> {
            self.inner.list_audit(tenant_id, limit).await
        }
        async fn publish_usage(&self, event: &minga_bus::UsageEvent) -> minga_bus::Result<()> {
            self.inner.publish_usage(event).await
        }

        async fn usage_events(
            &self,
            tenant_id: &str,
            since_unix_ms: u64,
            customer: Option<&str>,
            limit: usize,
        ) -> minga_bus::Result<Vec<minga_bus::UsageEvent>> {
            self.inner
                .usage_events(tenant_id, since_unix_ms, customer, limit)
                .await
        }

        async fn usage_totals(
            &self,
            since_unix_ms: u64,
        ) -> minga_bus::Result<Vec<(String, minga_bus::UsageTotals)>> {
            self.inner.usage_totals(since_unix_ms).await
        }

        async fn update_account_claim(&self, account_jwt: &str) -> minga_bus::Result<()> {
            self.inner.update_account_claim(account_jwt).await
        }

        async fn check_tenant_request_quota(
            &self,
            tenant_id: &str,
            window_start: u64,
            limit: u64,
        ) -> minga_bus::Result<bool> {
            self.inner
                .check_tenant_request_quota(tenant_id, window_start, limit)
                .await
        }
        async fn publish_tenant_event(
            &self,
            tenant_id: &str,
            subject: &str,
            payload: &[u8],
        ) -> minga_bus::Result<()> {
            self.inner
                .publish_tenant_event(tenant_id, subject, payload)
                .await
        }

        async fn put_assignment(&self, key: &str, value: &[u8]) -> minga_bus::Result<()> {
            self.inner.put_assignment(key, value).await
        }

        async fn get_assignment(&self, key: &str) -> minga_bus::Result<Option<Vec<u8>>> {
            self.inner.get_assignment(key).await
        }

        async fn list_assignments(
            &self,
            prefix: &str,
        ) -> minga_bus::Result<Vec<(String, Vec<u8>)>> {
            if self
                .assignments_offline
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(minga_bus::BusError::Connection("offline".into()));
            }
            self.inner.list_assignments(prefix).await
        }

        async fn delete_assignment(&self, key: &str) -> minga_bus::Result<()> {
            self.inner.delete_assignment(key).await
        }

        async fn watch_assignments(&self, prefix: &str) -> minga_bus::Result<KvStream> {
            self.inner.watch_assignments(prefix).await
        }

        async fn put_status(&self, key: &str, value: &[u8]) -> minga_bus::Result<()> {
            self.inner.put_status(key, value).await
        }

        async fn get_status(&self, key: &str) -> minga_bus::Result<Option<Vec<u8>>> {
            self.inner.get_status(key).await
        }

        async fn list_status(&self) -> minga_bus::Result<Vec<(String, Vec<u8>)>> {
            self.inner.list_status().await
        }

        async fn watch_status(&self) -> minga_bus::Result<KvStream> {
            self.inner.watch_status().await
        }
        async fn put_tenant_status(
            &self,
            tenant_id: &str,
            key: &str,
            value: &[u8],
        ) -> minga_bus::Result<()> {
            self.inner.put_tenant_status(tenant_id, key, value).await
        }

        async fn get_tenant_status(
            &self,
            tenant_id: &str,
            key: &str,
        ) -> minga_bus::Result<Option<Vec<u8>>> {
            if self
                .status_offline
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(minga_bus::BusError::Kv("status offline".into()));
            }
            self.inner.get_tenant_status(tenant_id, key).await
        }

        async fn list_tenant_status(
            &self,
            tenant_id: &str,
        ) -> minga_bus::Result<Vec<(String, Vec<u8>)>> {
            self.inner.list_tenant_status(tenant_id).await
        }

        async fn list_all_tenant_status(
            &self,
            tenant_ids: &[String],
        ) -> minga_bus::Result<Vec<(String, String, Vec<u8>)>> {
            self.inner.list_all_tenant_status(tenant_ids).await
        }

        async fn refresh_lease(&self, node_id: u64, registration: &[u8]) -> minga_bus::Result<()> {
            self.inner.refresh_lease(node_id, registration).await
        }

        async fn is_alive(&self, node_id: u64) -> minga_bus::Result<bool> {
            self.inner.is_alive(node_id).await
        }

        async fn list_alive_nodes(&self) -> minga_bus::Result<HashSet<u64>> {
            self.inner.list_alive_nodes().await
        }

        async fn watch_leases(&self) -> minga_bus::Result<KvStream> {
            self.inner.watch_leases().await
        }

        async fn request(
            &self,
            subject: &str,
            payload: &[u8],
            timeout: Duration,
        ) -> minga_bus::Result<Vec<u8>> {
            self.inner.request(subject, payload, timeout).await
        }

        async fn subscribe_requests(
            &self,
            subject: &str,
        ) -> minga_bus::Result<minga_bus::RequestStream> {
            self.inner.subscribe_requests(subject).await
        }

        async fn reply(&self, subject: &str, payload: &[u8]) -> minga_bus::Result<()> {
            self.inner.reply(subject, payload).await
        }

        async fn publish_log(&self, task_id: &str, entry: &LogEntry) -> minga_bus::Result<()> {
            self.inner.publish_log(task_id, entry).await
        }

        async fn publish_node_log(
            &self,
            node_id: u64,
            task_id: &str,
            entry: &LogEntry,
        ) -> minga_bus::Result<()> {
            self.inner.publish_node_log(node_id, task_id, entry).await
        }
        async fn publish_tenant_node_log(
            &self,
            tenant_id: &str,
            node_id: u64,
            task_id: &str,
            entry: &LogEntry,
        ) -> minga_bus::Result<()> {
            self.inner
                .publish_tenant_node_log(tenant_id, node_id, task_id, entry)
                .await
        }

        async fn subscribe_logs(
            &self,
            task_id: &str,
        ) -> minga_bus::Result<minga_bus::LogEventStream> {
            self.inner.subscribe_logs(task_id).await
        }
        async fn subscribe_tenant_logs(
            &self,
            tenant_id: &str,
            task_id: &str,
        ) -> minga_bus::Result<minga_bus::LogEventStream> {
            self.inner.subscribe_tenant_logs(tenant_id, task_id).await
        }

        async fn log_history(
            &self,
            task_id: &str,
            tail: usize,
        ) -> minga_bus::Result<Vec<LogEntry>> {
            self.inner.log_history(task_id, tail).await
        }
        async fn tenant_log_history(
            &self,
            tenant_id: &str,
            task_id: &str,
            tail: usize,
        ) -> minga_bus::Result<Vec<LogEntry>> {
            self.inner
                .tenant_log_history(tenant_id, task_id, tail)
                .await
        }
    }

    #[tokio::test]
    async fn assignments_are_node_scoped_idempotent_and_stop_removed_tasks() {
        let (supervisor, runtime, bus) = setup(7).await;
        write_assignment(&bus, &assignment("first")).await;
        write_assignment(&bus, &assignment("second")).await;
        write_assignment(&bus, &assignment_on("other-node", 8)).await;

        assert_eq!(supervisor.reconcile_once().await.unwrap(), 2);
        assert_eq!(runtime.container_count(), 2);
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 0);
        bus.delete_assignment(&subjects::kv_assignment_task("default", 7, "first"))
            .await
            .unwrap();
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(runtime.container_count(), 1);
        assert_eq!(supervisor.running_tasks().await, vec!["second".to_string()]);
    }

    #[tokio::test]
    async fn start_failure_does_not_crash_and_retries_assignment() {
        let (supervisor, runtime, bus) = setup(7).await;
        *runtime.fail_starts.lock().unwrap() = true;
        write_assignment(&bus, &assignment("task-1")).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 0);
        assert_eq!(supervisor.running_count().await, 0);

        *runtime.fail_starts.lock().unwrap() = false;
        expire_start_backoff(&supervisor).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(runtime.container_count(), 1);
    }

    /// Makes every backed-off start due now, as if its delay had passed.
    async fn expire_start_backoff(supervisor: &Supervisor) {
        let now = std::time::Instant::now();
        for backoff in supervisor.start_backoff.lock().await.values_mut() {
            backoff.next_retry = now;
        }
    }

    async fn start_failures(supervisor: &Supervisor, task_id: &str) -> Option<u32> {
        supervisor
            .start_backoff
            .lock()
            .await
            .get(task_id)
            .map(|b| b.failures)
    }

    #[test]
    fn start_backoff_doubles_from_two_seconds_and_caps_at_five_minutes() {
        let secs: Vec<u64> = (1..=10).map(|n| start_backoff_delay(n).as_secs()).collect();
        assert_eq!(secs, vec![2, 4, 8, 16, 32, 64, 128, 256, 300, 300]);
        assert_eq!(start_backoff_delay(u32::MAX), START_BACKOFF_MAX);
    }

    #[tokio::test]
    async fn failed_start_backs_off_and_a_success_resets_it() {
        let (supervisor, runtime, bus) = setup(7).await;
        *runtime.fail_starts.lock().unwrap() = true;
        write_assignment(&bus, &assignment("bad")).await;

        supervisor.reconcile_once().await.unwrap();
        assert_eq!(start_failures(&supervisor, "bad").await, Some(1));
        // The next pass comes before the 2 s delay: no new attempt.
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(start_failures(&supervisor, "bad").await, Some(1));
        let next = supervisor.start_backoff.lock().await["bad"].next_retry;
        let wait = next - std::time::Instant::now();
        assert!(wait > Duration::from_secs(1) && wait <= Duration::from_secs(2));

        expire_start_backoff(&supervisor).await;
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(start_failures(&supervisor, "bad").await, Some(2));
        let next = supervisor.start_backoff.lock().await["bad"].next_retry;
        assert!(next - std::time::Instant::now() > Duration::from_secs(3));

        *runtime.fail_starts.lock().unwrap() = false;
        expire_start_backoff(&supervisor).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(start_failures(&supervisor, "bad").await, None);
    }

    #[tokio::test]
    async fn crashed_task_restarts_while_a_failed_start_backs_off() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut crashing = assignment("crashing");
        crashing.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: None,
            window_secs: None,
        };
        write_assignment(&bus, &crashing).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);

        *runtime.fail_starts.lock().unwrap() = true;
        write_assignment(&bus, &assignment("bad")).await;
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(start_failures(&supervisor, "bad").await, Some(1));

        *runtime.fail_starts.lock().unwrap() = false;
        let container = runtime.list().await[0].id.clone();
        runtime.mark_failed(&container);
        // One pass restarts the crashed task; the backed-off one is not tried.
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(
            supervisor.running_tasks().await,
            vec!["crashing".to_string()]
        );
        assert_eq!(start_failures(&supervisor, "bad").await, Some(1));
    }

    /// Rewinds a task's recorded run start, as if its run had begun `by`
    /// ago (#257 tests: a run longer than the window resets the count).
    /// No-op before the task's first failure (no restart state yet).
    async fn rewind_last_start(supervisor: &Supervisor, task_id: &str, by: Duration) {
        let mut states = supervisor.restart_states.lock().await;
        if let Some(state) = states.get_mut(task_id) {
            state.last_start = state.last_start.checked_sub(by).unwrap_or(state.last_start);
        }
    }

    async fn restart_attempts(supervisor: &Supervisor, task_id: &str) -> Option<u32> {
        supervisor
            .restart_states
            .lock()
            .await
            .get(task_id)
            .map(|s| s.attempts)
    }

    /// #257 AC: a run that lasts past the window resets the attempt count,
    /// so with max_attempts 2 a third crash after a long run still restarts.
    #[tokio::test]
    async fn a_run_past_the_window_resets_the_attempt_count_257() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("flaky");
        desired.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: Some(2),
            window_secs: Some(60),
        };
        write_assignment(&bus, &desired).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);

        // Two quick crashes inside the window: attempts 1, then 2.
        for expected in [1, 2] {
            let container = runtime.list().await[0].id.clone();
            runtime.mark_failed(&container);
            assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
            assert_eq!(restart_attempts(&supervisor, "flaky").await, Some(expected));
        }
        // The next run outlasts the 60s window: the count resets, so this
        // crash restarts (attempts back to 1) instead of hitting max 2.
        rewind_last_start(&supervisor, "flaky", Duration::from_secs(86_400)).await;
        let container = runtime.list().await[0].id.clone();
        runtime.mark_failed(&container);
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(restart_attempts(&supervisor, "flaky").await, Some(1));
        assert_eq!(actual_status(&bus, 7, "flaky").await.restarts, 3);
        assert_eq!(
            actual_status(&bus, 7, "flaky").await.state,
            TaskActualState::Running
        );
    }

    /// #257 AC: three crashes a day apart under max_attempts 3 keep
    /// restarting — each run outlasted the window, resetting the count.
    #[tokio::test]
    async fn crashes_a_day_apart_keep_restarting_257() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("flaky");
        desired.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: Some(3),
            window_secs: Some(60),
        };
        write_assignment(&bus, &desired).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);

        for crash in 1..=3u32 {
            rewind_last_start(&supervisor, "flaky", Duration::from_secs(86_400)).await;
            let container = runtime.list().await[0].id.clone();
            runtime.mark_failed(&container);
            assert_eq!(
                supervisor.reconcile_once().await.unwrap(),
                1,
                "crash {crash}"
            );
            assert_eq!(restart_attempts(&supervisor, "flaky").await, Some(1));
            assert_eq!(actual_status(&bus, 7, "flaky").await.restarts, crash);
        }
        assert_eq!(
            actual_status(&bus, 7, "flaky").await.state,
            TaskActualState::Running
        );
    }

    /// #257 AC: three crashes inside the window stop restarting once
    /// max_attempts is reached — the count is not reset.
    #[tokio::test]
    async fn crashes_inside_the_window_stop_at_max_attempts_257() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("flaky");
        desired.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: Some(3),
            window_secs: Some(3600),
        };
        write_assignment(&bus, &desired).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);

        for _ in 0..3 {
            let container = runtime.list().await[0].id.clone();
            runtime.mark_failed(&container);
            assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        }
        assert_eq!(actual_status(&bus, 7, "flaky").await.restarts, 3);
        // A fourth crash is still inside the window: attempts 3 >= max 3,
        // so no restart is scheduled, the task is failed for good and its
        // restart state is dropped.
        let container = runtime.list().await[0].id.clone();
        runtime.mark_failed(&container);
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 0);
        assert!(supervisor.running_tasks().await.is_empty());
        assert_eq!(
            actual_status(&bus, 7, "flaky").await.state,
            TaskActualState::Failed
        );
        assert_eq!(restart_attempts(&supervisor, "flaky").await, None);
    }

    #[tokio::test]
    async fn removed_assignment_drops_its_start_backoff() {
        let (supervisor, runtime, bus) = setup(7).await;
        *runtime.fail_starts.lock().unwrap() = true;
        write_assignment(&bus, &assignment("bad")).await;
        supervisor.reconcile_once().await.unwrap();
        bus.delete_assignment(&subjects::kv_assignment_task("default", 7, "bad"))
            .await
            .unwrap();
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(start_failures(&supervisor, "bad").await, None);
    }

    #[tokio::test]
    async fn supervisor_starts_from_assignment_kv() {
        let bus = MemoryBus::new();
        let assignment = assignment("task-1");
        let bytes = minga_state::codec::encode_wire(&assignment).unwrap();
        bus.put_assignment(
            &subjects::kv_assignment_task("default", 7, "task-1"),
            &bytes,
        )
        .await
        .unwrap();
        let supervisor =
            Supervisor::with_bus(Arc::new(MockRuntime::new()), bus, assignment.node_id);

        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(supervisor.running_tasks().await, vec!["task-1".to_string()]);
    }

    #[tokio::test]
    async fn startup_adopts_assigned_containers_and_stops_the_rest() {
        let (supervisor, runtime, bus) = setup(7).await;
        runtime
            .start(&"kept".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime
            .start(&"orphan".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime
            .start(&"dead-orphan".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime.mark_failed("mock-0003");
        write_assignment(&bus, &assignment("kept")).await;

        assert_eq!(supervisor.recover_running_containers().await, 2);
        assert_eq!(runtime.container_count(), 1);
        assert_eq!(supervisor.running_tasks().await, vec!["kept".to_string()]);
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 0);

        bus.delete_assignment(&subjects::kv_assignment_task("default", 7, "kept"))
            .await
            .unwrap();
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(runtime.container_count(), 0);
    }
    #[tokio::test]
    async fn startup_adopts_a_desired_container_that_reads_unknown() {
        let (supervisor, runtime, bus) = setup(7).await;
        let container = runtime
            .start(&"kept".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime.set_status(&container, ContainerStatus::Unknown);
        write_assignment(&bus, &assignment("kept")).await;

        assert_eq!(supervisor.recover_running_containers().await, 0);
        assert_eq!(runtime.container_count(), 1);
        assert_eq!(supervisor.running_tasks().await, vec!["kept".to_string()]);
    }
    #[tokio::test]
    async fn a_container_unknown_at_startup_then_running_is_never_stopped() {
        let (supervisor, runtime, bus) = setup(7).await;
        let container = runtime
            .start(&"kept".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime.set_status(&container, ContainerStatus::Unknown);
        let mut desired = assignment("kept");
        desired.spec.restart_policy.condition = RestartCondition::OnFailure;
        write_assignment(&bus, &desired).await;

        assert_eq!(supervisor.recover_running_containers().await, 0);
        supervisor.reconcile_once().await.unwrap();
        runtime.set_status(&container, ContainerStatus::Running);
        supervisor.reconcile_once().await.unwrap();

        assert_eq!(runtime.container_count(), 1);
        assert_eq!(runtime.list().await[0].id, container);
        assert_eq!(runtime.list().await[0].status, ContainerStatus::Running);
    }
    #[tokio::test]
    async fn first_pass_adopts_a_desired_container_that_reads_unknown() {
        let (supervisor, runtime, bus) = setup(7).await;
        let container = runtime
            .start(&"kept".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime.set_status(&container, ContainerStatus::Unknown);
        write_assignment(&bus, &assignment("kept")).await;

        supervisor.reconcile_once().await.unwrap();

        assert_eq!(runtime.list().await[0].id, container);
        assert_eq!(runtime.container_count(), 1);
    }
    #[tokio::test]
    async fn startup_restarts_routed_egress_containers_instead_of_adopting() {
        let (supervisor, runtime, bus) = setup(7).await;
        runtime
            .start(&"routed".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        let mut routed = assignment("routed");
        routed.spec.labels.insert(
            minga_state::types::REQUIRED_EGRESS_LABEL.to_string(),
            "true".to_string(),
        );
        write_assignment(&bus, &routed).await;

        // The stop counts like any other startup cleanup.
        assert_eq!(supervisor.recover_running_containers().await, 1);
        // Its in-memory egress token is gone, so it is not adopted.
        assert!(supervisor.running_tasks().await.is_empty());
        assert_eq!(runtime.container_count(), 0);
    }

    fn routed_assignment(task_id: &str) -> TaskAssignment {
        let mut routed = assignment(task_id);
        routed.spec.labels.insert(
            minga_state::types::REQUIRED_EGRESS_LABEL.to_string(),
            "true".to_string(),
        );
        routed
    }

    async fn container_of(runtime: &MockRuntime, task_id: &str) -> Vec<String> {
        runtime
            .list()
            .await
            .into_iter()
            .filter(|container| container.task_id == task_id)
            .map(|container| container.id)
            .collect()
    }

    #[tokio::test]
    async fn reconcile_restarts_a_routed_container_that_startup_recovery_missed() {
        let (supervisor, runtime, bus) = setup(7).await;
        let old = runtime
            .start(&"routed".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        // Startup recovery could not read assignments, so nothing was adopted.
        write_assignment(&bus, &routed_assignment("routed")).await;

        supervisor.reconcile_once().await.unwrap();
        let now = container_of(&runtime, "routed").await;
        assert_eq!(now.len(), 1);
        assert_ne!(now[0], old, "the stale-token container must not be adopted");
    }

    /// A node of tenant `acme` with `--tenant-bind-root`, and the sources of
    /// one bind it allows and one it refuses.
    async fn setup_binds() -> (
        Supervisor,
        Arc<MockRuntime>,
        Arc<MemoryBus>,
        tempfile::TempDir,
    ) {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(root.path().join("acme/data")).unwrap();
        let policy = crate::runtime::BindPolicy::new("acme", Some(root.path().to_path_buf()));
        let runtime = Arc::new(MockRuntime::new().with_bind_policy(policy));
        let bus = MemoryBus::new();
        let supervisor = Supervisor::with_tenant_bus(runtime.clone(), bus.clone(), 7, "acme");
        (supervisor, runtime, bus, root)
    }

    /// Assigns `task_id` with a bind of `source` on the `acme` node.
    async fn assign_bind(bus: &MemoryBus, task_id: &str, source: &str) {
        let mut assignment = assignment(task_id);
        assignment.spec.mounts = vec![minga_state::types::ServiceMount {
            kind: minga_state::types::MountKind::Bind,
            source: source.to_string(),
            target: "/s".to_string(),
            read_only: true,
        }];
        bus.put_assignment(
            &subjects::kv_assignment_task("acme", 7, task_id),
            &minga_state::codec::encode_wire(&assignment).unwrap(),
        )
        .await
        .unwrap();
    }

    async fn acme_status(bus: &MemoryBus, task_id: &str) -> TaskStatusReport {
        let key = subjects::kv_node_task_status(7, task_id);
        let bytes = bus.get_tenant_status("acme", &key).await.unwrap().unwrap();
        TaskStatusReport::from_bytes(&bytes).unwrap()
    }

    /// A container left by a process that did not apply the bind rule.
    async fn leftover(runtime: &MockRuntime, task_id: &str) -> String {
        runtime
            .start(&task_id.to_string(), &TaskSpec::default())
            .await
            .unwrap()
    }

    fn assert_refused(report: &TaskStatusReport) {
        let error = report.last_error.as_deref().unwrap_or_default();
        assert!(error.contains("bind mount source `/etc`"), "{error}");
        assert_ne!(report.state, TaskActualState::Running);
    }

    #[tokio::test]
    async fn startup_stops_a_running_container_whose_bind_is_refused() {
        let (supervisor, runtime, bus, root) = setup_binds().await;
        let allowed = root.path().join("acme/data").display().to_string();
        let kept = leftover(&runtime, "kept").await;
        leftover(&runtime, "refused").await;
        assign_bind(&bus, "kept", &allowed).await;
        assign_bind(&bus, "refused", "/etc").await;

        assert_eq!(supervisor.recover_running_containers().await, 1);
        assert_eq!(supervisor.running_tasks().await, vec!["kept".to_string()]);
        assert_eq!(container_of(&runtime, "kept").await, vec![kept]);
        assert!(container_of(&runtime, "refused").await.is_empty());
        assert_refused(&acme_status(&bus, "refused").await);

        // The restart is refused for the same reason.
        supervisor.reconcile_once().await.unwrap();
        assert!(container_of(&runtime, "refused").await.is_empty());
        assert_refused(&acme_status(&bus, "refused").await);
    }

    #[tokio::test]
    async fn a_refused_container_that_will_not_stop_is_not_adopted_and_is_retried() {
        let (supervisor, runtime, bus, _root) = setup_binds().await;
        let old = leftover(&runtime, "refused").await;
        assign_bind(&bus, "refused", "/etc").await;

        *runtime.fail_stops.lock().unwrap() = true;
        supervisor.recover_running_containers().await;
        supervisor.reconcile_once().await.unwrap();
        assert!(supervisor.running_tasks().await.is_empty());
        assert_eq!(container_of(&runtime, "refused").await, vec![old]);
        assert_refused(&acme_status(&bus, "refused").await);

        *runtime.fail_stops.lock().unwrap() = false;
        supervisor.reconcile_once().await.unwrap();
        assert!(container_of(&runtime, "refused").await.is_empty());
        assert_refused(&acme_status(&bus, "refused").await);
    }

    #[tokio::test]
    async fn reconcile_stops_a_refused_container_that_startup_recovery_missed() {
        let (supervisor, runtime, bus, root) = setup_binds().await;
        let allowed = root.path().join("acme/data").display().to_string();
        // Another task already runs, so the first-pass adoption is not taken.
        assign_bind(&bus, "kept", &allowed).await;
        supervisor.reconcile_once().await.unwrap();
        leftover(&runtime, "refused").await;
        assign_bind(&bus, "refused", "/etc").await;

        supervisor.reconcile_once().await.unwrap();
        assert!(container_of(&runtime, "refused").await.is_empty());
        assert_eq!(supervisor.running_tasks().await, vec!["kept".to_string()]);
        assert_refused(&acme_status(&bus, "refused").await);
    }

    #[tokio::test]
    async fn first_pass_adoption_refuses_a_refused_bind() {
        let (supervisor, runtime, bus, _root) = setup_binds().await;
        leftover(&runtime, "refused").await;
        assign_bind(&bus, "refused", "/etc").await;

        supervisor.reconcile_once().await.unwrap();
        assert!(supervisor.running_tasks().await.is_empty());
        assert!(container_of(&runtime, "refused").await.is_empty());
        assert_refused(&acme_status(&bus, "refused").await);
    }

    #[tokio::test]
    async fn startup_stops_a_running_container_whose_volume_source_is_a_path() {
        let (supervisor, runtime, bus) = setup(7).await;
        leftover(&runtime, "escaped").await;
        let mut escaped = assignment("escaped");
        escaped.spec.mounts = vec![minga_state::types::ServiceMount {
            kind: minga_state::types::MountKind::Volume,
            source: "/etc".to_string(),
            target: "/s".to_string(),
            read_only: false,
        }];
        write_assignment(&bus, &escaped).await;

        // One stopped, none adopted.
        assert_eq!(supervisor.recover_running_containers().await, 1);
        assert!(supervisor.running_tasks().await.is_empty());
        assert!(container_of(&runtime, "escaped").await.is_empty());
    }

    #[tokio::test]
    async fn reconcile_retries_a_failed_routed_stop_before_restarting() {
        let (supervisor, runtime, bus) = setup(7).await;
        let old = runtime
            .start(&"routed".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime
            .start(&"plain".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        write_assignment(&bus, &routed_assignment("routed")).await;
        write_assignment(&bus, &assignment("plain")).await;

        *runtime.fail_stops.lock().unwrap() = true;
        supervisor.recover_running_containers().await;
        // The plain task is adopted; the routed stop failed, so it must not
        // be adopted or started next to its stale container.
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(container_of(&runtime, "routed").await, vec![old.clone()]);
        assert_eq!(supervisor.running_tasks().await, vec!["plain".to_string()]);

        *runtime.fail_stops.lock().unwrap() = false;
        supervisor.reconcile_once().await.unwrap();
        let now = container_of(&runtime, "routed").await;
        assert_eq!(now.len(), 1);
        assert_ne!(now[0], old);
    }

    #[tokio::test]
    async fn reconcile_does_not_start_a_routed_task_while_the_inventory_is_unknown() {
        let (supervisor, runtime, bus) = setup(7).await;
        let old = runtime
            .start(&"routed".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        write_assignment(&bus, &routed_assignment("routed")).await;

        *runtime.fail_lists.lock().unwrap() = true;
        supervisor.reconcile_once().await.unwrap();
        *runtime.fail_lists.lock().unwrap() = false;
        // An empty inventory would have hidden the stale container.
        assert_eq!(container_of(&runtime, "routed").await, vec![old.clone()]);

        supervisor.reconcile_once().await.unwrap();
        let now = container_of(&runtime, "routed").await;
        assert_eq!(now.len(), 1);
        assert_ne!(now[0], old);
    }

    #[tokio::test]
    async fn reconcile_keeps_retrying_a_failed_routed_stop_after_its_assignment_is_gone() {
        let (supervisor, runtime, bus) = setup(7).await;
        let old = runtime
            .start(&"routed".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        runtime
            .start(&"plain".to_string(), &TaskSpec::default())
            .await
            .unwrap();
        write_assignment(&bus, &routed_assignment("routed")).await;
        write_assignment(&bus, &assignment("plain")).await;

        *runtime.fail_stops.lock().unwrap() = true;
        supervisor.recover_running_containers().await;
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(container_of(&runtime, "routed").await, vec![old]);

        bus.delete_assignment(&subjects::kv_assignment_task("default", 7, "routed"))
            .await
            .unwrap();
        *runtime.fail_stops.lock().unwrap() = false;
        supervisor.reconcile_once().await.unwrap();
        assert!(container_of(&runtime, "routed").await.is_empty());
        assert_eq!(supervisor.running_tasks().await, vec!["plain".to_string()]);
    }

    #[tokio::test]
    async fn assignment_from_older_format_version_is_refused_loudly() {
        let bus = MemoryBus::new();
        let mut bytes = minga_state::codec::encode_wire(&assignment("task-1")).unwrap();
        bytes[0] = bytes[0].wrapping_add(1);
        bus.put_assignment(
            &subjects::kv_assignment_task("default", 7, "task-1"),
            &bytes,
        )
        .await
        .unwrap();
        let source = Assignments::new_for_tenant(bus, Some(7), "default");

        assert!(source.list().await.is_err());
    }
    #[tokio::test]
    async fn bus_unreachable_preserves_tasks_then_stops_only_removed_assignments() {
        let inner = MemoryBus::new();
        let bus = Arc::new(ToggleBus {
            inner: inner.clone(),
            assignments_offline: std::sync::atomic::AtomicBool::new(false),
            status_offline: std::sync::atomic::AtomicBool::new(false),
        });
        write_assignment(&inner, &assignment("keep")).await;
        write_assignment(&inner, &assignment("move")).await;
        let runtime = Arc::new(MockRuntime::new());
        let supervisor = Supervisor::with_bus(runtime.clone(), bus.clone(), 7);
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 2);
        assert_eq!(runtime.container_count(), 2);

        bus.assignments_offline
            .store(true, std::sync::atomic::Ordering::SeqCst);
        inner
            .delete_assignment(&subjects::kv_assignment_task("default", 7, "move"))
            .await
            .unwrap();
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 0);
        assert_eq!(runtime.container_count(), 2);

        bus.assignments_offline
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(runtime.container_count(), 1);
        assert_eq!(supervisor.running_tasks().await, vec!["keep".to_string()]);
    }
    #[tokio::test]
    async fn status_logs_and_restart_follow_assignment() {
        let bus = MemoryBus::new();
        let mut desired = assignment("task-1");
        desired.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: None,
            window_secs: None,
        };
        let bytes = minga_state::codec::encode_wire(&desired).unwrap();
        bus.put_assignment(
            &subjects::kv_assignment_task("default", 7, "task-1"),
            &bytes,
        )
        .await
        .unwrap();
        let runtime = Arc::new(MockRuntime::new());
        let supervisor = Supervisor::with_bus(runtime.clone(), bus.clone(), 7);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;

        let status = bus
            .get_tenant_status("default", &subjects::kv_node_task_status(7, "task-1"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            TaskStatusReport::from_bytes(&status).unwrap().state,
            TaskActualState::Running
        );
        assert!(!bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .is_empty());

        let failed_container = runtime.list().await[0].id.clone();
        runtime.mark_failed(&failed_container);
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(runtime.list().await.len(), 1);
    }
    #[tokio::test]
    async fn healthcheck_gates_running_then_an_unhealthy_task_restarts() {
        let bus = MemoryBus::new();
        let mut desired = assignment("task-1");
        desired.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: None,
            window_secs: None,
        };
        desired.spec.healthcheck = Some(minga_state::types::Healthcheck {
            test: vec!["CMD".to_string(), "true".to_string()],
            interval_secs: Some(0),
            timeout_secs: Some(1),
            start_period_secs: Some(0),
            retries: Some(1),
        });
        write_assignment(&bus, &desired).await;
        let runtime = Arc::new(MockRuntime::new());
        let supervisor = Supervisor::with_bus(runtime.clone(), bus.clone(), desired.node_id);
        for _ in 0..100 {
            supervisor.reconcile_once().await.unwrap();
            if actual_status(&bus, 7, "task-1").await.state == TaskActualState::Running {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            actual_status(&bus, 7, "task-1").await.state,
            TaskActualState::Running
        );
        let container = runtime.list().await[0].id.clone();
        runtime.exec_codes.lock().unwrap().insert(container, 1);
        for _ in 0..100 {
            supervisor.reconcile_once().await.unwrap();
            if actual_status(&bus, 7, "task-1").await.restarts > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(actual_status(&bus, 7, "task-1").await.restarts, 1);
    }
    #[tokio::test]
    async fn agent_assignments_start_stop() {
        let (supervisor, runtime, executor, bus) = setup_with_agent(7).await;
        write_assignment(&bus, &agent_assignment("agent-1")).await;
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(runtime.container_count(), 0);
        assert_eq!(executor.agent_count(), 1);

        bus.delete_assignment(&subjects::kv_assignment_task("default", 7, "agent-1"))
            .await
            .unwrap();
        assert_eq!(supervisor.reconcile_once().await.unwrap(), 1);
        assert_eq!(executor.agent_count(), 0);
    }

    #[tokio::test]
    async fn agent_assignment_without_executor_is_not_started() {
        let (supervisor, runtime, bus) = setup(7).await;
        write_assignment(&bus, &agent_assignment("agent-1")).await;

        assert_eq!(supervisor.reconcile_once().await.unwrap(), 0);
        assert_eq!(runtime.container_count(), 0);
    }

    #[tokio::test]
    async fn an_unknown_state_for_one_pass_does_not_stop_the_task() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("task-1");
        desired.spec.restart_policy.condition = RestartCondition::OnFailure;
        write_assignment(&bus, &desired).await;
        supervisor.reconcile_once().await.unwrap();
        let container = runtime.list().await[0].id.clone();

        runtime.set_status(&container, ContainerStatus::Unknown);
        supervisor.reconcile_once().await.unwrap();
        runtime.set_status(&container, ContainerStatus::Running);
        supervisor.reconcile_once().await.unwrap();

        assert_eq!(runtime.list().await[0].id, container);
        assert_eq!(runtime.container_count(), 1);
        let status = actual_status(&bus, 7, "task-1").await;
        assert_eq!(status.state, TaskActualState::Running);
        assert_eq!(status.last_error, None);
    }

    #[tokio::test]
    async fn five_unknown_passes_report_the_task_failed_not_exited_zero() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("task-1");
        desired.spec.restart_policy.condition = RestartCondition::None;
        write_assignment(&bus, &desired).await;
        supervisor.reconcile_once().await.unwrap();
        let container = runtime.list().await[0].id.clone();
        runtime.set_status(&container, ContainerStatus::Unknown);

        for _ in 1..UNKNOWN_PASSES_BEFORE_FAILED {
            supervisor.reconcile_once().await.unwrap();
            assert_eq!(runtime.container_count(), 1);
        }
        supervisor.reconcile_once().await.unwrap();

        assert_eq!(runtime.container_count(), 0);
        let status = actual_status(&bus, 7, "task-1").await;
        assert_eq!(status.state, TaskActualState::Failed);
        assert_eq!(status.last_error.as_deref(), Some(failure::STATE_UNKNOWN));
        assert_eq!(status.last_exit_code, None);
    }

    #[tokio::test]
    async fn unknown_passes_only_count_when_consecutive() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("task-1");
        desired.spec.restart_policy.condition = RestartCondition::None;
        write_assignment(&bus, &desired).await;
        supervisor.reconcile_once().await.unwrap();
        let container = runtime.list().await[0].id.clone();

        // Four UNKNOWN reads, one Running read, four more: never five in a row.
        for round in 0..2 {
            runtime.set_status(&container, ContainerStatus::Unknown);
            for _ in 1..UNKNOWN_PASSES_BEFORE_FAILED {
                supervisor.reconcile_once().await.unwrap();
            }
            if round == 0 {
                runtime.set_status(&container, ContainerStatus::Running);
                supervisor.reconcile_once().await.unwrap();
            }
        }

        assert_eq!(runtime.list().await[0].id, container);
        let status = actual_status(&bus, 7, "task-1").await;
        assert_eq!(status.state, TaskActualState::Running);
    }

    #[tokio::test]
    async fn five_unknown_passes_restart_an_on_failure_task() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("task-1");
        desired.spec.restart_policy.condition = RestartCondition::OnFailure;
        write_assignment(&bus, &desired).await;
        supervisor.reconcile_once().await.unwrap();
        let container = runtime.list().await[0].id.clone();
        runtime.set_status(&container, ContainerStatus::Unknown);

        for _ in 0..UNKNOWN_PASSES_BEFORE_FAILED {
            supervisor.reconcile_once().await.unwrap();
        }

        let containers = runtime.list().await;
        assert_eq!(containers.len(), 1);
        assert_ne!(containers[0].id, container);
        assert_eq!(containers[0].status, ContainerStatus::Running);
    }

    #[tokio::test]
    async fn a_task_given_up_as_unknown_stays_failed_when_its_stop_fails() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("task-1");
        desired.spec.restart_policy.condition = RestartCondition::None;
        write_assignment(&bus, &desired).await;
        supervisor.reconcile_once().await.unwrap();
        let container = runtime.list().await[0].id.clone();
        runtime.set_status(&container, ContainerStatus::Unknown);
        *runtime.fail_stops.lock().unwrap() = true;

        for _ in 0..UNKNOWN_PASSES_BEFORE_FAILED + 1 {
            supervisor.reconcile_once().await.unwrap();
        }

        let status = actual_status(&bus, 7, "task-1").await;
        assert_eq!(status.state, TaskActualState::Failed);
        assert_eq!(status.last_error.as_deref(), Some(failure::STATE_UNKNOWN));
    }

    #[tokio::test]
    async fn terminal_container_is_not_restarted_while_assignment_remains() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut desired = assignment("task-1");
        desired.spec.restart_policy.condition = RestartCondition::None;
        write_assignment(&bus, &desired).await;
        supervisor.reconcile_once().await.unwrap();
        let container = runtime.list().await[0].id.clone();
        runtime.mark_failed(&container);

        supervisor.reconcile_once().await.unwrap();
        assert_eq!(runtime.container_count(), 0);
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(runtime.container_count(), 0);
    }

    fn one_time(task_id: &str, condition: RestartCondition) -> TaskAssignment {
        let mut job = assignment(task_id);
        job.spec.restart_policy.condition = condition;
        job
    }

    /// Runs `job` until it exited with `code` and the supervisor recorded it.
    async fn run_to_exit(
        supervisor: &Supervisor,
        runtime: &MockRuntime,
        bus: &MemoryBus,
        job: &TaskAssignment,
        code: i32,
    ) {
        write_assignment(bus, job).await;
        supervisor.reconcile_once().await.unwrap();
        let container = container_of(runtime, &job.task_id).await.remove(0);
        runtime.mark_failed_with_code(&container, code);
        supervisor.reconcile_once().await.unwrap();
        assert!(container_of(runtime, &job.task_id).await.is_empty());
    }

    #[tokio::test]
    async fn a_finished_task_stays_finished_after_a_supervisor_restart() {
        for (condition, code) in [
            (RestartCondition::None, 0),
            (RestartCondition::None, 3),
            (RestartCondition::OnFailure, 0),
        ] {
            let (first, runtime, bus) = setup(7).await;
            let job = one_time("migrate", condition);
            run_to_exit(&first, &runtime, &bus, &job, code).await;

            let second = Supervisor::with_bus(runtime.clone(), bus.clone(), 7);
            second.reconcile_once().await.unwrap();
            second.reconcile_once().await.unwrap();
            assert_eq!(runtime.container_count(), 0, "{condition:?} exit {code}");
        }
    }

    #[tokio::test]
    async fn an_interrupted_task_starts_again_after_a_supervisor_restart() {
        let (first, _, bus) = setup(7).await;
        write_assignment(&bus, &one_time("migrate", RestartCondition::None)).await;
        first.reconcile_once().await.unwrap();
        assert_eq!(
            actual_status(&bus, 7, "migrate").await.state,
            TaskActualState::Running
        );

        // A reboot: the container is gone and nobody saw it exit.
        let runtime = Arc::new(MockRuntime::new());
        let second = Supervisor::with_bus(runtime.clone(), bus.clone(), 7);
        second.reconcile_once().await.unwrap();
        assert_eq!(runtime.container_count(), 1);
    }

    #[tokio::test]
    async fn a_task_waits_while_its_last_report_cannot_be_read() {
        let (first, runtime, inner) = setup(7).await;
        let job = one_time("migrate", RestartCondition::None);
        run_to_exit(&first, &runtime, &inner, &job, 0).await;
        write_assignment(&inner, &one_time("web", RestartCondition::Any)).await;

        let bus = Arc::new(ToggleBus {
            inner: inner.clone(),
            assignments_offline: std::sync::atomic::AtomicBool::new(false),
            status_offline: std::sync::atomic::AtomicBool::new(true),
        });
        let second = Supervisor::with_bus(runtime.clone(), bus.clone(), 7);
        second.reconcile_once().await.unwrap();
        assert_eq!(second.running_tasks().await, vec!["web".to_string()]);

        bus.status_offline
            .store(false, std::sync::atomic::Ordering::SeqCst);
        second.reconcile_once().await.unwrap();
        assert_eq!(second.running_tasks().await, vec!["web".to_string()]);
    }

    #[tokio::test]
    async fn a_finished_task_runs_again_when_it_is_removed_and_deployed_again() {
        let (first, runtime, bus) = setup(7).await;
        let job = one_time("migrate", RestartCondition::None);
        run_to_exit(&first, &runtime, &bus, &job, 0).await;

        let second = Supervisor::with_bus(runtime.clone(), bus.clone(), 7);
        second.reconcile_once().await.unwrap();
        bus.delete_assignment(&subjects::kv_assignment_task("default", 7, "migrate"))
            .await
            .unwrap();
        second.reconcile_once().await.unwrap();
        write_assignment(&bus, &job).await;
        second.reconcile_once().await.unwrap();
        assert_eq!(runtime.container_count(), 1);
    }

    #[tokio::test]
    async fn a_task_that_finished_while_the_supervisor_was_down_stays_finished() {
        let (first, runtime, bus) = setup(7).await;
        write_assignment(&bus, &one_time("migrate", RestartCondition::None)).await;
        first.reconcile_once().await.unwrap();
        let container = container_of(&runtime, "migrate").await.remove(0);
        drop(first);
        runtime.mark_failed_with_code(&container, 0);
        // containerd lists an exited container as stopped.
        runtime.set_status(&container, ContainerStatus::Stopped);

        let second = Supervisor::with_bus(runtime.clone(), bus.clone(), 7);
        second.clean_up_after_restart().await;
        second.reconcile_once().await.unwrap();
        assert_eq!(runtime.container_count(), 0);
        let status = actual_status(&bus, 7, "migrate").await;
        assert_eq!(status.state, TaskActualState::Stopped);
        assert_eq!(status.last_exit_code, Some(0));
    }

    #[tokio::test]
    async fn container_logs_are_not_republished_after_the_cursor_advances() {
        let (supervisor, _, bus) = setup(7).await;
        write_assignment(&bus, &assignment("task-1")).await;
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let first_count = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert!(first_count > 0);

        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        assert_eq!(
            bus.tenant_log_history("default", "task-1", 0)
                .await
                .unwrap()
                .len(),
            first_count
        );
    }
    #[tokio::test]
    async fn completed_agent_result_is_published_as_a_log() {
        let (supervisor, _, executor, bus) = setup_with_agent(7).await;
        *executor.auto_complete.lock().unwrap() = true;
        write_assignment(&bus, &agent_assignment("agent-1")).await;

        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        assert!(!bus
            .tenant_log_history("default", "agent-1", 0)
            .await
            .unwrap()
            .is_empty());
    }
    fn dns_net(id: &str) -> minga_state::types::Network {
        minga_state::types::Network {
            id: id.to_string(),
            tenant_id: "default".to_string(),
            name: id.to_string(),
            driver: "bridge".to_string(),
            attachable: true,
            subnet: None,
            wg_port: None,
            labels: Default::default(),
        }
    }

    fn dns_task(
        node_id: NodeId,
        task_id: &str,
        service: &str,
        stack: &str,
        ip: &str,
    ) -> minga_state::types::NetworkDnsTask {
        minga_state::types::NetworkDnsTask {
            node_id,
            task_id: task_id.to_string(),
            service_name: service.to_string(),
            stack: stack.to_string(),
            ip: ip.to_string(),
        }
    }

    fn v4(a: u8, b: u8, c: u8, d: u8) -> std::net::Ipv4Addr {
        std::net::Ipv4Addr::new(a, b, c, d)
    }

    #[test]
    fn dns_records_come_from_network_assignment_entries() {
        let record = NetworkAssignment {
            network: dns_net("network-1"),
            tasks: vec![
                dns_task(7, "task-1", "web", "plant", "10.0.0.10"),
                dns_task(8, "task-2", "web", "plant", "10.0.0.11"),
            ],
        };
        let remote_only = NetworkAssignment {
            network: dns_net("network-2"),
            tasks: vec![dns_task(8, "task-3", "web", "plant", "10.0.1.12")],
        };

        let dns = build_dns_store(&[record, remote_only], 7);
        let client = v4(10, 0, 0, 10);
        // Remote tasks on a shared network resolve; a network with no local
        // task contributes nothing.
        assert_eq!(
            dns.resolve_for(client, &minga_net::dns::service_fqdn("web", "plant")),
            vec![v4(10, 0, 0, 10), v4(10, 0, 0, 11)]
        );
        // The bare name, `tasks.<service>` and the `<stack>.<service>` form
        // v1.3.0-rc.1 answered to resolve to the same tasks.
        for name in ["web", "tasks.web", "plant.web"] {
            assert_eq!(dns.resolve_for(client, name).len(), 2, "{name}");
        }
        assert!(dns
            .resolve_for(client, "task-3.web.plant.minga.local")
            .is_empty());
    }

    /// Issue #200 symptom 1: `proxy` on `front`, `app` on `front` and `back`,
    /// `db` on `back`. The proxy sees only app's `front` address; the app is
    /// on both and sees both networks.
    #[test]
    fn dns_answers_only_with_addresses_on_the_clients_networks() {
        let front = NetworkAssignment {
            network: dns_net("front"),
            tasks: vec![
                dns_task(7, "proxy-1", "proxy", "shop", "10.1.0.2"),
                dns_task(7, "app-1", "app", "shop", "10.1.0.3"),
            ],
        };
        let back = NetworkAssignment {
            network: dns_net("back"),
            tasks: vec![
                dns_task(7, "app-1", "app", "shop", "10.2.0.3"),
                dns_task(7, "db-1", "db", "shop", "10.2.0.4"),
            ],
        };
        let dns = build_dns_store(&[front, back], 7);
        let proxy = v4(10, 1, 0, 2);
        let app_on_front = v4(10, 1, 0, 3);
        let app_on_back = v4(10, 2, 0, 3);
        let db = v4(10, 2, 0, 4);

        // The proxy is only on `front`.
        for name in [
            "app",
            "tasks.app",
            "shop.app",
            "app.shop.minga.local",
            "app-1.app.shop.minga.local",
        ] {
            assert_eq!(
                dns.resolve_for(proxy, name),
                vec![v4(10, 1, 0, 3)],
                "{name}"
            );
        }
        assert!(dns.resolve_for(proxy, "db").is_empty());
        // The db is only on `back`.
        assert_eq!(dns.resolve_for(db, "app"), vec![app_on_back]);
        assert!(dns.resolve_for(db, "proxy").is_empty());
        // A task on both networks resolves both, whichever gateway its
        // query arrived on (its resolv.conf names the first network's).
        for from in [app_on_front, app_on_back] {
            assert_eq!(dns.resolve_for(from, "proxy"), vec![proxy]);
            assert_eq!(dns.resolve_for(from, "db"), vec![db]);
            assert_eq!(
                dns.resolve_for(from, "tasks.app"),
                vec![app_on_front, app_on_back]
            );
        }
    }

    /// Issue #200 symptom 2: two stacks on one node, each with a `db`.
    #[test]
    fn dns_bare_names_do_not_cross_stacks() {
        let one = NetworkAssignment {
            network: dns_net("one_default"),
            tasks: vec![
                dns_task(7, "web-1", "web", "one", "10.1.0.2"),
                dns_task(7, "db-1", "db", "one", "10.1.0.3"),
            ],
        };
        let two = NetworkAssignment {
            network: dns_net("two_default"),
            tasks: vec![
                dns_task(7, "web-2", "web", "two", "10.2.0.2"),
                dns_task(7, "db-2", "db", "two", "10.2.0.3"),
            ],
        };
        let dns = build_dns_store(&[one, two], 7);
        assert_eq!(
            dns.resolve_for(v4(10, 1, 0, 2), "db"),
            vec![v4(10, 1, 0, 3)]
        );
        assert_eq!(
            dns.resolve_for(v4(10, 2, 0, 2), "db"),
            vec![v4(10, 2, 0, 3)]
        );
        // Another stack's FQDN is no more reachable than its bare name.
        assert!(dns
            .resolve_for(v4(10, 1, 0, 2), "db.two.minga.local")
            .is_empty());
    }

    /// Tenancy: a source that is no attached local task (another tenant's
    /// address, the host, a spoofed one) resolves nothing, so it gets the
    /// same not-found answer as a name that does not exist.
    #[test]
    fn dns_unknown_source_resolves_nothing() {
        let record = NetworkAssignment {
            network: dns_net("n"),
            tasks: vec![dns_task(7, "web-1", "web", "plant", "10.0.0.10")],
        };
        let dns = build_dns_store(&[record], 7);
        for stranger in [v4(10, 9, 9, 9), v4(127, 0, 0, 1)] {
            assert!(dns.resolve_for(stranger, "web").is_empty());
            assert!(dns
                .resolve_for(stranger, "web.plant.minga.local")
                .is_empty());
        }
    }

    // --- AC1 (supervisor level): sequence cursor keeps shipping past ring cap --

    /// The supervisor must keep publishing log chunks whose seq is higher than
    /// the cursor even when earlier chunks have been evicted. We simulate this
    /// by injecting high-seq chunks into MockRuntime and asserting all of them
    /// are delivered to the bus exactly once.
    #[tokio::test]
    async fn seq_cursor_keeps_shipping_past_ring_eviction_ac1() {
        use crate::runtime::ContainerLog;
        use crate::runtime::LogStream as RtStream;

        let (supervisor, runtime, bus) = setup(7).await;
        write_assignment(&bus, &assignment("task-1")).await;
        supervisor.reconcile_once().await.unwrap();

        let container_id = runtime.list().await[0].id.clone();

        // Inject 20 chunks with seqs 1..=20 (simulating a full ring after
        // eviction — we only provide the surviving 20 of some larger set).
        let injected: Vec<ContainerLog> = (1u64..=20)
            .map(|s| ContainerLog {
                stream: RtStream::Stdout,
                data: format!("chunk-{s}\n").into_bytes(),
                seq: s,
            })
            .collect();
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id.clone(), injected.clone());

        // First reconcile: all 20 must ship.
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let after_first = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(after_first, 20, "all 20 surviving chunks must ship");

        // Second reconcile with same ring: nothing new must ship.
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let after_second = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(after_second, 20, "no chunk must be re-published");

        // Now simulate the ring evicting the first 10 and adding 10 new ones
        // (seqs 11..=30) — cursor is at 20, so only seqs 21..=30 ship.
        let evicted_ring: Vec<ContainerLog> = (11u64..=30)
            .map(|s| ContainerLog {
                stream: RtStream::Stdout,
                data: format!("chunk-{s}\n").into_bytes(),
                seq: s,
            })
            .collect();
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id, evicted_ring);

        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let after_third = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(after_third, 30, "seqs 21-30 must ship (10 new)");
    }

    // --- AC2 (supervisor level): gap counted once, not re-published -----------

    /// When chunks are dropped before the cursor reaches them the supervisor
    /// must NOT re-publish surviving chunks already in the ring (no-duplicate
    /// invariant) AND must count the gap **at most once per gap** (the cursor
    /// advances past the gap on the first pass, so the warn condition cannot
    /// fire a second time for the same gap).
    ///
    /// We assert three things:
    /// (a) chunks ship: 5 new entries appear after the gap pass.
    /// (b) no re-send: a second reconcile with the SAME gap data adds 0 entries.
    /// (c) gap fires exactly once: a third reconcile with a fresh second gap adds
    ///     5 more entries, proving the gap path is still live — it fires when a
    ///     new gap appears but not for the already-seen one (cursor past it).
    ///
    /// Together (a)+(b) prove: cursor advances on the first gap pass and the
    /// warn path is taken exactly once per gap, not per chunk and not zero times.
    #[tokio::test]
    async fn seq_gap_is_not_republished_ac2() {
        use crate::runtime::ContainerLog;
        use crate::runtime::LogStream as RtStream;

        // Install a scoped subscriber that counts the gap-warn events.
        // `set_default` uses a thread-local guard; because this is a
        // single-threaded tokio test and all reconcile_once() calls are
        // awaited inline (no cross-thread spawns touch the warn path),
        // the counter sees every WARN event emitted in this test.
        let gap_warn_count = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(WarnCounter {
            count: gap_warn_count.clone(),
            target: "gap counted",
        });
        let _guard = tracing::subscriber::set_default(subscriber);

        let (supervisor, runtime, bus) = setup(7).await;
        write_assignment(&bus, &assignment("task-1")).await;
        supervisor.reconcile_once().await.unwrap();

        let container_id = runtime.list().await[0].id.clone();

        // First pass: no gap — cursor advances to seq 5; warn must NOT fire.
        let first_batch: Vec<ContainerLog> = (1u64..=5)
            .map(|s| ContainerLog {
                stream: RtStream::Stdout,
                data: format!("chunk-{s}\n").into_bytes(),
                seq: s,
            })
            .collect();
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id.clone(), first_batch);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let count_a = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(count_a, 5, "first batch: 5 chunks published");
        assert_eq!(
            gap_warn_count.load(Ordering::SeqCst),
            0,
            "no gap in first pass: gap-warn must not fire"
        );

        // Now simulate: seqs 6-9 were written and evicted (never saw cursor).
        // The ring now only contains seqs 10..=14.
        let gap_batch: Vec<ContainerLog> = (10u64..=14)
            .map(|s| ContainerLog {
                stream: RtStream::Stdout,
                data: format!("chunk-{s}\n").into_bytes(),
                seq: s,
            })
            .collect();
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id.clone(), gap_batch.clone());
        // (a) Gap pass: 5 surviving chunks ship; cursor advances to 14.
        //     The gap-warn must fire EXACTLY ONCE (once per gap, not per chunk).
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let count_b = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(
            count_b, 10,
            "only the 5 surviving chunks after gap must ship (no re-send of 1-5)"
        );
        assert_eq!(
            gap_warn_count.load(Ordering::SeqCst),
            1,
            "first gap pass: gap-warn must fire exactly once (not once per chunk)"
        );

        // (b) Second reconcile with the SAME gap data: cursor == 14, first.seq == 10.
        // Condition `first.seq (10) > cursor+1 (15)` is false → warn CANNOT fire.
        // No new chunks are past the cursor either → 0 new publishes.
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id.clone(), gap_batch);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let count_c = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(
            count_c, 10,
            "second pass with same gap data: cursor past gap, no re-publish and no duplicate warn"
        );
        assert_eq!(
            gap_warn_count.load(Ordering::SeqCst),
            1,
            "same gap re-presented: gap-warn must NOT fire again (cursor already past it)"
        );

        // (c) A second distinct gap (seqs 15-19 evicted, ring has 20..=24) triggers
        // the warn path again — proving the warn fires once per new gap, not zero times.
        let second_gap_batch: Vec<ContainerLog> = (20u64..=24)
            .map(|s| ContainerLog {
                stream: RtStream::Stdout,
                data: format!("chunk-{s}\n").into_bytes(),
                seq: s,
            })
            .collect();
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id, second_gap_batch);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let count_d = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(
            count_d, 15,
            "second gap: 5 new chunks from second gap batch shipped"
        );
        assert_eq!(
            gap_warn_count.load(Ordering::SeqCst),
            2,
            "second distinct gap: gap-warn must fire exactly once more (total 2)"
        );
    }

    // --- AC4: first reconcile on an already-overflowed ring counts the gap ---

    /// Before the fix: cursor == 0 and `*cursor > 0` is false, so the gap is
    /// never counted.  This test MUST FAIL before the fix and PASS after.
    ///
    /// Setup: ring was written and overflowed before the first reconcile.
    /// Only seqs 5..=9 survive.  Cursor is 0 (nothing published yet).
    /// Expected: gap-warn fires exactly once (4 chunks dropped), all 5
    /// surviving chunks ship.  A second reconcile with the same ring data must
    /// NOT fire the warn again.
    #[tokio::test]
    async fn first_reconcile_on_overflowed_ring_counts_gap() {
        use crate::runtime::ContainerLog;
        use crate::runtime::LogStream as RtStream;

        let gap_warn_count = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(WarnCounter {
            count: gap_warn_count.clone(),
            target: "gap counted",
        });
        let _guard = tracing::subscriber::set_default(subscriber);

        let (supervisor, runtime, bus) = setup(7).await;
        write_assignment(&bus, &assignment("task-1")).await;

        // The MockRuntime assigns IDs as "mock-{:04}" starting at counter=1.
        // Inject the overflowed ring BEFORE the first reconcile so that when
        // stream_logs runs for the first time the cursor is 0 and the ring has
        // already overflowed.  Container ID is predictable: "mock-0001".
        let container_id = "mock-0001".to_string();
        // Ring already overflowed: seqs 1..=4 were evicted, only 5..=9 survive.
        let overflowed: Vec<ContainerLog> = (5u64..=9)
            .map(|s| ContainerLog {
                stream: RtStream::Stdout,
                data: format!("chunk-{s}\n").into_bytes(),
                seq: s,
            })
            .collect();
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id.clone(), overflowed.clone());

        // First reconcile: creates the container and calls stream_logs.
        // cursor == 0, first.seq == 5 → 4 dropped chunks.
        // AC4: gap-warn MUST fire exactly once.
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let after_first = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(after_first, 5, "all 5 surviving chunks must ship");
        assert_eq!(
            gap_warn_count.load(Ordering::SeqCst),
            1,
            "first reconcile on overflowed ring: gap-warn must fire exactly once"
        );

        // AC2 compatibility: second reconcile with the same ring must NOT
        // re-fire the warn (cursor is now at 9, past the gap).
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(container_id, overflowed);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        assert_eq!(
            gap_warn_count.load(Ordering::SeqCst),
            1,
            "same gap re-presented with cursor past it: gap-warn must NOT fire again"
        );
    }

    // --- AC3: fresh ring whose first chunk is seq 1 produces no gap warning ---

    /// A ring whose first (and only surviving) chunk carries seq 1 with a
    /// cursor of 0 means nothing was evicted — the warn must stay silent.
    #[tokio::test]
    async fn fresh_ring_no_gap_warning_ac3() {
        use crate::runtime::ContainerLog;
        use crate::runtime::LogStream as RtStream;

        let gap_warn_count = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(WarnCounter {
            count: gap_warn_count.clone(),
            target: "gap counted",
        });
        let _guard = tracing::subscriber::set_default(subscriber);

        let (supervisor, runtime, bus) = setup(7).await;
        write_assignment(&bus, &assignment("task-1")).await;

        // Inject seq=1 before the first reconcile so cursor is 0 when
        // stream_logs first runs — this is the "fresh ring, nothing evicted" case.
        // Container ID is predictable: mock-0001.
        let fresh: Vec<ContainerLog> = vec![ContainerLog {
            stream: RtStream::Stdout,
            data: b"hello\n".to_vec(),
            seq: 1,
        }];
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert("mock-0001".to_string(), fresh);

        // First reconcile: cursor==0, first.seq==1 → 1 > 0+1 is false → no gap.
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let count = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap()
            .len();
        assert_eq!(count, 1, "single fresh chunk must ship");
        assert_eq!(
            gap_warn_count.load(Ordering::SeqCst),
            0,
            "fresh ring with seq==1 and cursor==0: gap-warn must NOT fire"
        );
    }

    // --- #276: log shipping ships from its own task; restarts never wait ---

    fn log_chunks(from: u64, to: u64) -> Vec<crate::runtime::ContainerLog> {
        use crate::runtime::LogStream as RtStream;
        (from..=to)
            .map(|s| crate::runtime::ContainerLog {
                stream: RtStream::Stdout,
                data: format!("chunk-{s}\n").into_bytes(),
                seq: s,
            })
            .collect()
    }

    fn dropped_metric_total() -> f64 {
        ["buffer_full", "publish_failed"]
            .iter()
            .map(|reason| {
                minga_telemetry::METRICS
                    .log_chunks_dropped_total
                    .with_label_values(&[reason])
                    .get()
            })
            .sum()
    }

    /// AC1 (#276): with the bus hanging on every log publish (NATS sidecar
    /// stopped, JetStream ack never arrives), a crashed task must still
    /// restart within one reconcile pass. Before the fix `stream_logs`
    /// awaited each publish inline, so `check_restarts` never ran.
    #[tokio::test]
    async fn crashed_task_restarts_while_log_publish_hangs_276_ac1() {
        let (supervisor, runtime, bus) = setup(7).await;
        let mut logging = assignment("logging");
        logging.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: None,
            window_secs: None,
        };
        let mut crashed = assignment("crashed");
        crashed.spec.restart_policy = minga_state::types::RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 0,
            max_attempts: None,
            window_secs: None,
        };
        write_assignment(&bus, &logging).await;
        write_assignment(&bus, &crashed).await;
        supervisor.reconcile_once().await.unwrap();
        assert_eq!(runtime.container_count(), 2);

        // The logging task writes chunks steadily...
        let logging_container = runtime
            .list()
            .await
            .iter()
            .find(|c| c.task_id == "logging")
            .unwrap()
            .id
            .clone();
        runtime
            .injected_logs
            .lock()
            .unwrap()
            .insert(logging_container, log_chunks(1, 50));

        // ...the NATS sidecar "stops" (every log publish hangs forever)...
        bus.set_hang_logs(true);
        // ...and the other task crashes.
        let crashed_container = runtime
            .list()
            .await
            .iter()
            .find(|c| c.task_id == "crashed")
            .unwrap()
            .id
            .clone();
        runtime.mark_failed(&crashed_container);

        // One pass must restart the crashed task even though log shipping
        // waits on JetStream: reconcile_once must complete, not hang.
        let actions = tokio::time::timeout(Duration::from_secs(10), supervisor.reconcile_once())
            .await
            .expect("reconcile_once must not wait on JetStream log acks (#276)")
            .unwrap();
        assert!(actions >= 1, "crashed task must restart in the same pass");
        assert!(
            supervisor
                .running_tasks()
                .await
                .contains(&"crashed".to_string()),
            "crashed task must be running again after one pass"
        );
    }

    /// AC2 (#276): when the bus is down and the bounded ship buffer fills,
    /// the oldest chunks are dropped and every drop is counted in
    /// `minga_log_chunks_dropped_total`.
    #[tokio::test]
    async fn dropped_log_chunks_are_counted_while_bus_is_down_276_ac2() {
        // Drive the shipper directly so the counts are exact (no background
        // drainer racing the assertions).
        let shipper = LogShipper::new(4);
        let memory = MemoryBus::new();
        memory.set_fail_logs(true);
        let bus: Arc<dyn EventBus> = memory;

        let metric_before = dropped_metric_total();

        // 10 chunks into a buffer of 4: 6 dropped as oldest (buffer_full)...
        for s in 1..=10u64 {
            shipper
                .enqueue(LogEntry::stdout("task-1", format!("chunk-{s}\n")))
                .await;
        }
        assert_eq!(shipper.dropped_count(), 6, "oldest 6 chunks dropped");
        // ...then the drainer fails all 4 remaining publishes (bus down).
        shipper.drain(&bus, "default", 7).await;
        assert_eq!(
            shipper.dropped_count(),
            10,
            "6 buffer_full + 4 publish_failed drops, all counted"
        );

        // AC2: the drops are visible in the metric, not just the local counter.
        let metric_after = dropped_metric_total();
        assert_eq!(
            metric_after - metric_before,
            10.0,
            "every dropped chunk must be counted in minga_log_chunks_dropped_total"
        );
        assert!(
            bus.tenant_log_history("default", "task-1", 0)
                .await
                .unwrap()
                .is_empty(),
            "nothing may reach the bus while it is down"
        );
    }

    /// AC3 (#276): after the bus returns, log shipping resumes without a
    /// node restart.
    #[tokio::test]
    async fn logs_resume_after_bus_returns_276_ac3() {
        let (supervisor, runtime, bus) = setup(7).await;
        write_assignment(&bus, &assignment("task-1")).await;
        supervisor.reconcile_once().await.unwrap();

        let container_id = runtime.list().await[0].id.clone();
        let inject = |from: u64, to: u64| {
            runtime
                .injected_logs
                .lock()
                .unwrap()
                .insert(container_id.clone(), log_chunks(from, to));
        };

        inject(1, 5);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        assert_eq!(
            bus.tenant_log_history("default", "task-1", 0)
                .await
                .unwrap()
                .len(),
            5,
            "chunks before the outage ship normally"
        );

        // Bus goes down: chunks 6-8 are dropped (counted), then it returns.
        bus.set_fail_logs(true);
        inject(6, 8);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        bus.set_fail_logs(false);

        // New chunks after the outage ship normally — no node restart.
        inject(9, 12);
        supervisor.reconcile_once().await.unwrap();
        supervisor.flush_logs().await;
        let history = bus
            .tenant_log_history("default", "task-1", 0)
            .await
            .unwrap();
        assert_eq!(history.len(), 9, "5 before the outage + 4 after recovery");
        assert_eq!(history.last().unwrap().data, b"chunk-12\n".to_vec());
    }
}
