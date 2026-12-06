use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use thiserror::Error;

/// How long the supervisor may go without finishing a pass before `/healthz`
/// fails. Startup counts as a pass, so a slow containerd start gets this long too.
pub const SUPERVISOR_STALL: Duration = Duration::from_secs(60);

#[derive(Debug, Error)]
pub enum HealthError {
    #[error("not ready: {0}")]
    NotReady(String),
    #[error("not live: {0}")]
    NotLive(String),
}

/// When the supervisor last finished a pass. Clones share the same clock.
#[derive(Clone)]
pub struct SupervisorProgress {
    start: Instant,
    /// Milliseconds after `start` of the last finished pass.
    last_pass_ms: Arc<AtomicU64>,
}

impl Default for SupervisorProgress {
    fn default() -> Self {
        Self::new()
    }
}

impl SupervisorProgress {
    pub fn new() -> Self {
        Self {
            start: Instant::now(),
            last_pass_ms: Arc::default(),
        }
    }

    pub fn pass_finished(&self) {
        let ms = self.start.elapsed().as_millis() as u64;
        self.last_pass_ms.store(ms, Ordering::Relaxed);
    }

    fn check_at(&self, now: Instant) -> Result<(), HealthError> {
        let last = self.start + Duration::from_millis(self.last_pass_ms.load(Ordering::Relaxed));
        let idle = now.saturating_duration_since(last);
        if idle > SUPERVISOR_STALL {
            return Err(HealthError::NotLive(format!(
                "supervisor has not finished a pass for {}s",
                idle.as_secs()
            )));
        }
        Ok(())
    }
}

/// Liveness probe — 200 OK means process is alive.
#[derive(Clone, Default)]
pub struct Healthz;

impl Healthz {
    pub fn check(&self) -> Result<(), HealthError> {
        Ok(())
    }
}

/// Readiness probe — 200 OK means node can serve traffic.
#[derive(Clone)]
pub struct Readyz {
    state: ReadyState,
}

impl Readyz {
    pub fn new(state: ReadyState) -> Self {
        Self { state }
    }

    pub fn check(&self) -> Result<(), HealthError> {
        self.state.check()
    }
}

/// Readiness flags, updated by components as they become ready. Clones
/// share the same flags, so a probe task can update what a handler reads.
#[derive(Clone)]
pub struct ReadyState {
    raft_ready: Arc<AtomicBool>,
    /// `None` for processes that run without a bus (e.g. `minga api`).
    bus_connected: Option<Arc<AtomicBool>>,
    /// `None` for processes that run no supervisor; `/healthz` then always passes.
    supervisor: Option<SupervisorProgress>,
}

impl Default for ReadyState {
    fn default() -> Self {
        Self::new()
    }
}

impl ReadyState {
    /// Ready when Raft has a leader and the bus is connected.
    pub fn new() -> Self {
        Self {
            raft_ready: Arc::default(),
            bus_connected: Some(Arc::default()),
            supervisor: None,
        }
    }

    /// Ready when Raft has a leader; there is no bus to check.
    pub fn without_bus() -> Self {
        Self {
            raft_ready: Arc::default(),
            bus_connected: None,
            supervisor: None,
        }
    }

    /// Makes `/healthz` fail once `progress` stalls for [`SUPERVISOR_STALL`].
    pub fn with_supervisor(mut self, progress: SupervisorProgress) -> Self {
        self.supervisor = Some(progress);
        self
    }

    /// Liveness for `/healthz`.
    pub fn live(&self) -> Result<(), HealthError> {
        self.supervisor
            .as_ref()
            .map_or(Ok(()), |progress| progress.check_at(Instant::now()))
    }

    pub fn set_raft_ready(&self, ready: bool) {
        self.raft_ready.store(ready, Ordering::Relaxed);
    }

    pub fn set_bus_connected(&self, connected: bool) {
        if let Some(flag) = &self.bus_connected {
            flag.store(connected, Ordering::Relaxed);
        }
    }

    pub fn check(&self) -> Result<(), HealthError> {
        if !self.raft_ready.load(Ordering::Relaxed) {
            return Err(HealthError::NotReady("raft not ready".into()));
        }
        if let Some(flag) = &self.bus_connected {
            if !flag.load(Ordering::Relaxed) {
                return Err(HealthError::NotReady("bus not connected".into()));
            }
        }
        Ok(())
    }
}

/// Alias for compatibility with lib.rs exports
pub type HealthState = ReadyState;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn clones_share_flags() {
        let ready = ReadyState::new();
        let probe = Readyz::new(ready.clone());
        assert!(probe.check().is_err());
        ready.set_raft_ready(true);
        assert!(probe.check().is_err(), "bus still down");
        ready.set_bus_connected(true);
        assert!(probe.check().is_ok());

        let api = ReadyState::without_bus();
        let probe = Readyz::new(api.clone());
        api.set_raft_ready(true);
        assert!(probe.check().is_ok());
    }

    #[test]
    fn healthz_fails_after_the_supervisor_stalls() {
        let progress = SupervisorProgress::new();
        let ready = ReadyState::new().with_supervisor(progress.clone());
        assert!(ready.live().is_ok(), "startup grace");
        let stalled = progress.start + SUPERVISOR_STALL + Duration::from_secs(1);
        assert!(progress.check_at(stalled).is_err());
        assert!(progress.check_at(progress.start + SUPERVISOR_STALL).is_ok());

        // A pass at the 30 s mark keeps it live until 90 s.
        progress.last_pass_ms.store(30_000, Ordering::Relaxed);
        assert!(progress.check_at(stalled).is_ok());
        assert!(progress
            .check_at(stalled + Duration::from_secs(30))
            .is_err());

        assert!(ReadyState::without_bus().live().is_ok(), "no supervisor");
    }

    async fn healthz_status(addr: std::net::SocketAddr) -> String {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        stream
            .write_all(b"GET /healthz HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).await.unwrap();
        response
    }

    #[tokio::test]
    async fn metrics_port_healthz_answers_503_once_the_supervisor_stalls() {
        let stalled = SupervisorProgress {
            start: Instant::now()
                .checked_sub(SUPERVISOR_STALL + Duration::from_secs(1))
                .expect("uptime past the stall window"),
            last_pass_ms: Arc::default(),
        };
        let addr = crate::serve(
            "127.0.0.1:0",
            ReadyState::new().with_supervisor(stalled.clone()),
        )
        .await
        .unwrap();
        let response = healthz_status(addr).await;
        assert!(response.starts_with("HTTP/1.1 503"), "{response}");
        assert!(
            response.contains("supervisor has not finished a pass"),
            "{response}"
        );

        stalled.pass_finished();
        let response = healthz_status(addr).await;
        assert!(response.starts_with("HTTP/1.1 200"), "{response}");
    }
}
