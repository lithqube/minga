//! Container runtime abstraction.
//!
//! The [`Runtime`] trait abstracts over the container runtime (containerd
//! in production, [`MockRuntime`] for testing). The supervisor talks to
//! the runtime exclusively through this trait, so the runtime can be
//! swapped without touching the supervisor logic.
//!
//! Phase 0 ships [`MockRuntime`], which simulates container lifecycle
//! in memory. A containerd-backed implementation comes in a later phase.

use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use minga_state::types::{MountKind, TaskId, TaskSpec, DEFAULT_TENANT_ID};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum RuntimeError {
    #[error("container `{0}` not found")]
    NotFound(String),
    #[error("failed to start container: {0}")]
    Start(String),
    #[error("failed to stop container: {0}")]
    Stop(String),
    #[error("runtime error: {0}")]
    Other(String),
}

/// The node's half of the bind rule (ADR 0008 §8). A node only gets tasks of
/// its own tenant, so one policy covers every start. The default policy is the
/// `default` tenant's, which is not restricted.
#[derive(Debug, Clone)]
pub struct BindPolicy {
    tenant_id: String,
    root: Option<PathBuf>,
}

impl Default for BindPolicy {
    fn default() -> Self {
        Self::new(DEFAULT_TENANT_ID, None)
    }
}

impl BindPolicy {
    /// `root` is the node's `--tenant-bind-root`.
    pub fn new(tenant_id: impl Into<String>, root: Option<PathBuf>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
            root,
        }
    }

    /// The path to mount for a bind `source`. For a tenant other than
    /// `default` it must resolve, after symlinks, to a direct child of
    /// `<root>/<tenant>/`, and the resolved path is returned. Creates nothing.
    ///
    /// Direct children only: no container ever mounts the tenant directory, so
    /// none can swap a component of the returned path for a symlink before the
    /// runtime mounts it. A deeper path could be swapped by a container that
    /// holds one of its parents.
    pub fn resolve(&self, source: &str) -> Result<String, RuntimeError> {
        if self.tenant_id == DEFAULT_TENANT_ID {
            return Ok(source.to_owned());
        }
        let refused = |why: String| {
            RuntimeError::Start(format!("bind mount source `{source}` is refused: {why}"))
        };
        let Some(root) = &self.root else {
            return Err(refused(format!(
                "this node has no --tenant-bind-root, so tenant `{}` has no bind mounts",
                self.tenant_id
            )));
        };
        // One message for every other cause: where a symlink leads, or whether
        // it exists, is not the tenant's to learn.
        self.direct_child(root, Path::new(source)).ok_or_else(|| {
            refused(format!(
                "it does not resolve to a direct child of `{}` on this node",
                root.join(&self.tenant_id).display()
            ))
        })
    }

    fn direct_child(&self, root: &Path, source: &Path) -> Option<String> {
        if !source.is_absolute() {
            return None;
        }
        // The tenant directory itself is not resolved: a symlinked one points
        // elsewhere and matches nothing.
        let dir = root.canonicalize().ok()?.join(&self.tenant_id);
        let resolved = match source.canonicalize() {
            Ok(resolved) => resolved,
            // A missing source is created at start, as for any bind.
            Err(error) if error.kind() == ErrorKind::NotFound => {
                let path = source
                    .parent()?
                    .canonicalize()
                    .ok()?
                    .join(source.file_name()?);
                // A dangling symlink is "not found" too, and creating through
                // it would leave the directory.
                match path.symlink_metadata() {
                    Err(error) if error.kind() == ErrorKind::NotFound => path,
                    _ => return None,
                }
            }
            Err(_) => return None,
        };
        if resolved.parent() != Some(dir.as_path()) {
            return None;
        }
        resolved.into_os_string().into_string().ok()
    }

    /// Whether every bind mount of `spec` passes [`Self::resolve`] and every
    /// volume mount names a volume.
    pub fn check(&self, spec: &TaskSpec) -> Result<(), RuntimeError> {
        spec.mounts.iter().try_for_each(|mount| match mount.kind {
            MountKind::Volume => mount.check_volume_name().map_err(RuntimeError::Start),
            MountKind::Bind => self.resolve(&mount.source).map(drop),
        })
    }
}

/// Status of a running (or stopped) container.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContainerStatus {
    Running,
    Stopped,
    Failed,
    /// The runtime could not tell (containerd UNKNOWN): neither running nor exited.
    Unknown,
}

impl ContainerStatus {
    /// Whether the container is no longer running.
    pub fn is_terminated(&self) -> bool {
        matches!(self, ContainerStatus::Stopped | ContainerStatus::Failed)
    }
}

/// A container's current state together with the exit code of its last run.
///
/// The exit code is `None` while the container is still running, and is
/// `Some(0)` for a container that exited successfully.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ContainerState {
    pub status: ContainerStatus,
    pub exit_code: Option<i32>,
}

/// Information about a container known to the runtime.
#[derive(Debug, Clone)]
pub struct ContainerInfo {
    pub id: String,
    pub task_id: TaskId,
    pub image: String,
    pub status: ContainerStatus,
}

/// A chunk of log output from a container.
#[derive(Debug, Clone)]
pub struct ContainerLog {
    pub stream: LogStream,
    pub data: Vec<u8>,
    /// Monotonic sequence number assigned by the ring (1-based, 0 = unset /
    /// mock). The supervisor uses this as the publish cursor so that dropped
    /// chunks do not freeze shipping.
    pub seq: u64,
}

/// Which output stream a log chunk came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogStream {
    Stdout,
    Stderr,
}

/// A container runtime. Implementations must be thread-safe.
#[async_trait]
pub trait Runtime: Send + Sync {
    /// Starts a container for the given task. Returns the container ID.
    async fn start(&self, task_id: &TaskId, spec: &TaskSpec) -> Result<String, RuntimeError>;
    async fn start_assigned(
        &self,
        task_id: &TaskId,
        spec: &TaskSpec,
        _networks: &[minga_state::types::Network],
    ) -> Result<String, RuntimeError> {
        self.start(task_id, spec).await
    }

    /// Stops and removes a container.
    async fn stop(&self, container_id: &str) -> Result<(), RuntimeError>;

    /// Lists all containers known to this runtime.
    async fn list(&self) -> Vec<ContainerInfo>;

    /// Like [`Runtime::list`], but a failed inventory is an error instead of
    /// an empty list, for callers that must not act on an unknown state.
    async fn try_list(&self) -> Result<Vec<ContainerInfo>, RuntimeError> {
        Ok(self.list().await)
    }

    /// Whether this node may make `spec`'s mounts, without side
    /// effects. The supervisor does not adopt a container that fails it.
    fn check_mounts(&self, _spec: &TaskSpec) -> Result<(), RuntimeError> {
        Ok(())
    }

    /// Establish runtime safeguards before startup cleanup or task recovery.
    async fn prepare_startup(&self) -> Result<(), RuntimeError> {
        Ok(())
    }

    /// Kill and delete all stopped/orphan tasks in the runtime namespace.
    /// Called once on supervisor startup to prevent AlreadyExists errors.
    async fn purge_stopped_tasks(&self);

    /// Returns the status of a container, or `None` when it is gone or the
    /// read failed.
    async fn status(&self, container_id: &str) -> Option<ContainerStatus>;

    /// Reads a container's state together with its exit code.
    ///
    /// The exit code is `Some(code)` once the container has exited. This is
    /// what lets restart policies distinguish `on-failure` from `always`.
    ///
    /// The answer is three-way: `Ok(Some(state))` when the runtime has the
    /// container, `Ok(None)` when it definitely does not have it (containerd
    /// `NotFound` — the task was deleted and is gone for good), and `Err`
    /// when the read itself failed. A read failure is transient: the
    /// container may still exist, so callers must not treat `Err` as gone.
    async fn state(&self, container_id: &str) -> Result<Option<ContainerState>, RuntimeError>;

    /// Returns recent log output for a container. `tail` limits the number
    /// of lines returned (0 = all available). Returns an empty vec if the
    /// container is not found or has no logs.
    async fn logs(&self, container_id: &str, tail: usize) -> Vec<ContainerLog>;

    /// Runs a command inside a running container and returns its exit
    /// code. Used for healthchecks.
    async fn exec(
        &self,
        container_id: &str,
        args: &[String],
        timeout: std::time::Duration,
    ) -> Result<i32, RuntimeError>;

    /// Force-kills a container's process. The container stays around, so
    /// the restart policy sees an ordinary exit.
    async fn kill(&self, container_id: &str) -> Result<(), RuntimeError>;

    /// Open log FIFOs and start readers for a container that the node adopted
    /// (i.e. was already running when the supervisor restarted). No-op when the
    /// runtime has no log capture directory or when readers are already running.
    async fn open_log_fifos(&self, _container_id: &str) {
        // Default: no-op. Runtimes without FIFO-based log capture ignore this.
    }
}

// --- MockRuntime ---------------------------------------------------------------

/// An in-memory mock runtime for testing. Simulates container lifecycle
/// without actually running anything.
///
/// Each `start()` call creates a fake container with a unique ID and
/// marks it as running. `stop()` marks it as stopped and removes it.
#[derive(Debug, Default)]
pub struct MockRuntime {
    bind_policy: BindPolicy,
    containers: Mutex<HashMap<String, MockContainer>>,
    counter: Mutex<u64>,
    /// If true, `start()` returns an error (to test failure handling).
    pub fail_starts: Mutex<bool>,
    /// If true, `stop()` returns an error (to test failed cleanup).
    pub fail_stops: Mutex<bool>,
    /// If true, the inventory fails: `try_list()` errors, `list()` is empty.
    pub fail_lists: Mutex<bool>,
    /// Container IDs that should report as `Failed` status.
    pub failed_containers: Mutex<HashSet<String>>,
    /// Exit codes for containers marked as failed. Defaults to 1.
    pub exit_codes: Mutex<HashMap<String, i32>>,
    /// What `exec()` returns per container. Defaults to 0 (healthy).
    pub exec_codes: Mutex<HashMap<String, i32>>,
    /// Per-container log overrides. When set, `logs()` returns these instead
    /// of the synthetic lines. Used to inject explicit `seq` values in tests.
    pub injected_logs: Mutex<HashMap<String, Vec<ContainerLog>>>,
}

#[derive(Debug, Clone)]
struct MockContainer {
    id: String,
    task_id: TaskId,
    image: String,
    status: ContainerStatus,
}

impl MockRuntime {
    pub fn new() -> Self {
        Self::default()
    }

    /// Refuses the bind mounts `policy` refuses, as a real runtime does.
    pub fn with_bind_policy(mut self, policy: BindPolicy) -> Self {
        self.bind_policy = policy;
        self
    }

    /// Returns the number of currently tracked containers.
    pub fn container_count(&self) -> usize {
        self.containers.lock().unwrap().len()
    }

    /// Mark a container as failed (for testing restart policies).
    pub fn mark_failed(&self, container_id: &str) {
        self.failed_containers
            .lock()
            .unwrap()
            .insert(container_id.to_string());
    }

    /// Mark a container as failed with a specific exit code.
    pub fn mark_failed_with_code(&self, container_id: &str, exit_code: i32) {
        self.failed_containers
            .lock()
            .unwrap()
            .insert(container_id.to_string());
        self.exit_codes
            .lock()
            .unwrap()
            .insert(container_id.to_string(), exit_code);
    }

    /// Set a container's status (for testing ambiguous runtime states).
    pub fn set_status(&self, container_id: &str, status: ContainerStatus) {
        if let Some(c) = self.containers.lock().unwrap().get_mut(container_id) {
            c.status = status;
        }
    }

    /// The exit code recorded for a failed container (default 1).
    fn failure_exit_code(&self, container_id: &str) -> i32 {
        self.exit_codes
            .lock()
            .unwrap()
            .get(container_id)
            .copied()
            .unwrap_or(1)
    }
}

#[async_trait]
impl Runtime for MockRuntime {
    async fn start(&self, task_id: &TaskId, spec: &TaskSpec) -> Result<String, RuntimeError> {
        if *self.fail_starts.lock().unwrap() {
            return Err(RuntimeError::Start("mock runtime: starts disabled".into()));
        }
        self.check_mounts(spec)?;

        let mut counter = self.counter.lock().unwrap();
        *counter += 1;
        let id = format!("mock-{:04}", *counter);
        drop(counter);

        let container = MockContainer {
            id: id.clone(),
            task_id: task_id.clone(),
            image: spec.image.clone(),
            status: ContainerStatus::Running,
        };

        self.containers
            .lock()
            .unwrap()
            .insert(id.clone(), container);

        tracing::info!(task_id = %task_id, container = %id, image = %spec.image, "mock runtime: started container");
        Ok(id)
    }

    async fn stop(&self, container_id: &str) -> Result<(), RuntimeError> {
        if *self.fail_stops.lock().unwrap() {
            return Err(RuntimeError::Stop("mock runtime: stops disabled".into()));
        }
        let mut containers = self.containers.lock().unwrap();
        match containers.get_mut(container_id) {
            Some(c) => {
                tracing::info!(container = %container_id, task_id = %c.task_id, "mock runtime: stopped container");
                c.status = ContainerStatus::Stopped;
                containers.remove(container_id);
                Ok(())
            }
            None => Err(RuntimeError::NotFound(container_id.to_string())),
        }
    }

    async fn list(&self) -> Vec<ContainerInfo> {
        self.try_list().await.unwrap_or_default()
    }

    fn check_mounts(&self, spec: &TaskSpec) -> Result<(), RuntimeError> {
        self.bind_policy.check(spec)
    }

    async fn try_list(&self) -> Result<Vec<ContainerInfo>, RuntimeError> {
        if *self.fail_lists.lock().unwrap() {
            return Err(RuntimeError::Other(
                "mock runtime: inventory disabled".into(),
            ));
        }
        Ok(self
            .containers
            .lock()
            .unwrap()
            .values()
            .map(|c| ContainerInfo {
                id: c.id.clone(),
                task_id: c.task_id.clone(),
                image: c.image.clone(),
                status: c.status,
            })
            .collect())
    }

    async fn status(&self, container_id: &str) -> Option<ContainerStatus> {
        // Check if this container has been marked as failed.
        if self
            .failed_containers
            .lock()
            .unwrap()
            .contains(container_id)
        {
            return Some(ContainerStatus::Failed);
        }
        self.containers
            .lock()
            .unwrap()
            .get(container_id)
            .map(|c| c.status)
    }

    async fn state(&self, container_id: &str) -> Result<Option<ContainerState>, RuntimeError> {
        // A container the mock does not have is gone.
        let Some(status) = self.status(container_id).await else {
            return Ok(None);
        };
        // A failed container exited non-zero; a stopped one exited zero.
        let exit_code = match status {
            ContainerStatus::Running | ContainerStatus::Unknown => None,
            ContainerStatus::Failed => Some(self.failure_exit_code(container_id)),
            ContainerStatus::Stopped => Some(0),
        };
        Ok(Some(ContainerState { status, exit_code }))
    }

    async fn exec(
        &self,
        container_id: &str,
        _args: &[String],
        _timeout: std::time::Duration,
    ) -> Result<i32, RuntimeError> {
        if !self.containers.lock().unwrap().contains_key(container_id) {
            return Err(RuntimeError::NotFound(container_id.to_string()));
        }
        let codes = self.exec_codes.lock().unwrap();
        Ok(codes.get(container_id).copied().unwrap_or(0))
    }

    async fn kill(&self, container_id: &str) -> Result<(), RuntimeError> {
        self.mark_failed_with_code(container_id, 137);
        Ok(())
    }

    async fn logs(&self, container_id: &str, tail: usize) -> Vec<ContainerLog> {
        // Allow tests to inject exact sequences.
        if let Some(injected) = self
            .injected_logs
            .lock()
            .unwrap()
            .get(container_id)
            .cloned()
        {
            if tail > 0 && tail < injected.len() {
                return injected[injected.len() - tail..].to_vec();
            }
            return injected;
        }
        let containers = self.containers.lock().unwrap();
        let Some(c) = containers.get(container_id) else {
            return Vec::new();
        };
        // Generate synthetic log lines for the mock container.
        // seq is 1-based to match the real ring; mock sequences are fixed.
        let lines = vec![
            ContainerLog {
                stream: LogStream::Stdout,
                data: format!("[{}] starting {} (mock)\n", c.task_id, c.image).into_bytes(),
                seq: 1,
            },
            ContainerLog {
                stream: LogStream::Stdout,
                data: format!("[{}] listening on 0.0.0.0:8080\n", c.task_id).into_bytes(),
                seq: 2,
            },
            ContainerLog {
                stream: LogStream::Stdout,
                data: format!("[{}] ready (mock)\n", c.task_id).into_bytes(),
                seq: 3,
            },
        ];
        if tail > 0 && tail < lines.len() {
            lines[lines.len() - tail..].to_vec()
        } else {
            lines
        }
    }

    async fn purge_stopped_tasks(&self) {
        // No-op in the mock: tests manage container state directly.
    }
}

/// Convenience: wrap a runtime in `Arc` for sharing.
pub fn shared_runtime<R: Runtime + 'static>(runtime: R) -> Arc<dyn Runtime> {
    Arc::new(runtime)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `root/{acme/{data,file,app/data},other/data}` and `outside/secrets`,
    /// with symlinks in acme's directory that stay in it or leave it.
    #[cfg(unix)]
    fn bind_tree() -> (tempfile::TempDir, PathBuf) {
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        for sub in [
            "root/acme/data",
            "root/acme/app/data",
            "root/other/data",
            "outside/secrets",
        ] {
            std::fs::create_dir_all(base.join(sub)).unwrap();
        }
        std::fs::write(base.join("root/acme/file"), b"x").unwrap();
        for (link, target) in [
            ("root/acme/alias", "root/acme/data"),
            ("root/acme/escape", "outside/secrets"),
            ("root/acme/neighbour", "root/other/data"),
            ("root/acme/deeper", "root/acme/app/data"),
            ("root/acme/up", "root/acme"),
            ("root/acme/dangling", "outside/missing"),
            ("root/linked", "outside"),
            ("rootlink", "root"),
        ] {
            symlink(base.join(target), base.join(link)).unwrap();
        }
        (dir, base)
    }

    #[cfg(unix)]
    #[test]
    fn a_tenant_node_mounts_only_direct_children_after_symlinks() {
        let (_dir, base) = bind_tree();
        let at = |sub: &str| base.join(sub).display().to_string();
        // The root may itself be reached through a symlink.
        for root in ["root", "rootlink"] {
            let policy = BindPolicy::new("acme", Some(base.join(root)));
            for (source, mounted) in [
                ("data", "root/acme/data"),
                ("file", "root/acme/file"),
                ("alias", "root/acme/data"),
                ("new", "root/acme/new"),
            ] {
                let source = at(&format!("{root}/acme/{source}"));
                assert_eq!(policy.resolve(&source).unwrap(), at(mounted), "{source}");
            }
            for source in [
                "/".to_string(),
                "relative/path".to_string(),
                at(root),
                at(&format!("{root}/acme")),
                at(&format!("{root}/acme/app/data")),
                at(&format!("{root}/acme/app/new")),
                at(&format!("{root}/other/data")),
                at(&format!("{root}/acme/escape")),
                at(&format!("{root}/acme/neighbour")),
                at(&format!("{root}/acme/deeper")),
                at(&format!("{root}/acme/up")),
                at(&format!("{root}/acme/up/new/x")),
                at(&format!("{root}/acme/dangling")),
                at(&format!("{root}/acme/data/..")),
                at("outside/secrets"),
                at("outside/missing"),
            ] {
                let error = policy.resolve(&source).unwrap_err().to_string();
                assert!(error.contains(&format!("`{source}`")), "{error}");
                // Where a symlink leads is not the tenant's to learn.
                assert!(
                    source.contains("outside") || !error.contains("outside"),
                    "{error}"
                );
            }
        }
        // Checking creates nothing.
        assert!(!base.join("root/acme/new").exists());
        assert!(!base.join("outside/missing").exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_tenant_node_refuses_every_bind_without_a_usable_directory() {
        let (_dir, base) = bind_tree();
        let source = base.join("root/acme/data").display().to_string();
        let error = BindPolicy::new("acme", None).resolve(&source).unwrap_err();
        assert!(error.to_string().contains("--tenant-bind-root"), "{error}");
        for (tenant, root, source) in [
            ("acme", "missing-root", "root/acme/data"),
            ("nobody", "root", "root/nobody/data"),
            // A symlinked tenant directory is refused, not followed.
            ("linked", "root", "root/linked/secrets"),
        ] {
            let policy = BindPolicy::new(tenant, Some(base.join(root)));
            let source = base.join(source).display().to_string();
            assert!(policy.resolve(&source).is_err(), "{tenant} {source}");
        }
    }

    #[test]
    fn the_default_tenant_node_passes_bind_sources_through() {
        for policy in [
            BindPolicy::default(),
            BindPolicy::new("default", Some("/srv/binds".into())),
        ] {
            for source in ["/", "/var/lib/minga/secrets", "/does/not/exist"] {
                assert_eq!(policy.resolve(source).unwrap(), source);
            }
        }
    }

    fn spec(image: &str) -> TaskSpec {
        TaskSpec {
            image: image.to_string(),
            env: HashMap::new(),
            ports: Vec::new(),
            resources: Default::default(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn mock_start_and_stop() {
        let rt = MockRuntime::new();
        let id = rt
            .start(&"task-1".to_string(), &spec("nginx:latest"))
            .await
            .unwrap();
        assert_eq!(rt.container_count(), 1);
        assert_eq!(rt.status(&id).await, Some(ContainerStatus::Running));

        rt.stop(&id).await.unwrap();
        assert_eq!(rt.container_count(), 0);
        assert_eq!(rt.status(&id).await, None);
    }

    #[tokio::test]
    async fn mock_unique_ids() {
        let rt = MockRuntime::new();
        let id1 = rt.start(&"t1".to_string(), &spec("a")).await.unwrap();
        let id2 = rt.start(&"t2".to_string(), &spec("b")).await.unwrap();
        assert_ne!(id1, id2);
    }

    #[tokio::test]
    async fn mock_stop_missing() {
        let rt = MockRuntime::new();
        assert!(rt.stop("nonexistent").await.is_err());
    }

    #[tokio::test]
    async fn mock_fail_starts() {
        let rt = MockRuntime::new();
        *rt.fail_starts.lock().unwrap() = true;
        assert!(rt.start(&"t1".to_string(), &spec("a")).await.is_err());
    }

    #[tokio::test]
    async fn mock_list() {
        let rt = MockRuntime::new();
        rt.start(&"t1".to_string(), &spec("a")).await.unwrap();
        rt.start(&"t2".to_string(), &spec("b")).await.unwrap();
        let containers = rt.list().await;
        assert_eq!(containers.len(), 2);
        assert!(containers
            .iter()
            .all(|c| c.status == ContainerStatus::Running));
    }

    #[tokio::test]
    async fn mock_logs_returns_synthetic_output() {
        let rt = MockRuntime::new();
        let id = rt
            .start(&"t1".to_string(), &spec("nginx:latest"))
            .await
            .unwrap();

        let logs = rt.logs(&id, 0).await;
        assert_eq!(logs.len(), 3);
        assert!(logs.iter().all(|l| l.stream == LogStream::Stdout));
        assert!(String::from_utf8_lossy(&logs[0].data).contains("starting"));
        assert!(String::from_utf8_lossy(&logs[2].data).contains("ready"));
    }

    #[tokio::test]
    async fn mock_logs_tail_limits_output() {
        let rt = MockRuntime::new();
        let id = rt.start(&"t1".to_string(), &spec("a")).await.unwrap();

        let logs = rt.logs(&id, 1).await;
        assert_eq!(logs.len(), 1);
        assert!(String::from_utf8_lossy(&logs[0].data).contains("ready"));
    }

    #[tokio::test]
    async fn mock_logs_missing_container() {
        let rt = MockRuntime::new();
        let logs = rt.logs("nonexistent", 0).await;
        assert!(logs.is_empty());
    }
}
