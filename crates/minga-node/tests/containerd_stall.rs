//! A stopped containerd shim must not stop the supervisor restarting other
//! tasks (#275).
//!
//! Needs containerd, and the right to signal its shims (root). It has its own
//! test binary because a supervisor's first pass stops every container it was
//! not assigned, which would take other tests' containers with it.
//! `MINGA_REQUIRE_CONTAINERD=1` turns the skip into a failure (CI).

use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use minga_bus::{subjects, EventBus, MemoryBus};
use minga_node::containerd::client::ContainerdClient;
use minga_node::{ContainerStatus, ContainerdRuntime, Runtime, Supervisor};
use minga_state::types::{
    NodeId, RestartCondition, RestartPolicy, TaskAssignment, TaskSpec, DEFAULT_TENANT_ID,
};

const STUCK: &str = "minga-stall-stuck";
const CRASHED: &str = "minga-stall-crashed";

/// Sends `signal` to the shim of `task`; true when one was found.
fn signal_shim(signal: &str, task: &str) -> bool {
    Command::new("pkill")
        .args([signal, "-f", &format!("containerd-shim.*-id {task} ")])
        .status()
        .is_ok_and(|status| status.success())
}

/// Resumes the stopped shim, also when the test fails.
struct Resume;

impl Drop for Resume {
    fn drop(&mut self) {
        signal_shim("-CONT", STUCK);
    }
}

#[tokio::test]
async fn crashed_task_restarts_while_another_tasks_shim_is_stopped() {
    let socket = std::env::var("MINGA_CONTAINERD_SOCKET")
        .unwrap_or_else(|_| "/run/containerd/containerd.sock".into());
    let client = match ContainerdClient::connect(std::path::PathBuf::from(&socket)).await {
        Ok(client) => client,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    // A short deadline keeps the test fast.
    let runtime: Arc<dyn Runtime> = Arc::new(ContainerdRuntime::with_client(
        client.with_call_timeout(Duration::from_secs(5)),
    ));
    let bus = MemoryBus::new();
    let node_id: NodeId = 275;
    let supervisor = Supervisor::with_bus(runtime.clone(), bus.clone(), node_id);

    for task_id in [STUCK, CRASHED] {
        let _ = runtime.stop(task_id).await; // left over from an earlier run
        let assignment = TaskAssignment {
            task_id: task_id.into(),
            service_id: "test.stall".into(),
            service_name: "stall".into(),
            stack: "test".into(),
            node_id,
            spec: TaskSpec {
                image: "docker.io/library/busybox:latest".into(),
                command: vec!["sleep".into(), "3600".into()],
                restart_policy: RestartPolicy {
                    condition: RestartCondition::OnFailure,
                    delay_secs: 1,
                    max_attempts: None,
                    window_secs: None,
                },
                ..Default::default()
            },
            networks: Vec::new(),
        };
        bus.put_assignment(
            &subjects::kv_assignment_task(DEFAULT_TENANT_ID, node_id, task_id),
            &minga_state::codec::encode_wire(&assignment).unwrap(),
        )
        .await
        .unwrap();
    }
    supervisor.reconcile_once().await.unwrap();
    for task_id in [STUCK, CRASHED] {
        assert_eq!(
            runtime.status(task_id).await,
            Some(ContainerStatus::Running),
            "{task_id} did not start"
        );
    }

    assert!(signal_shim("-STOP", STUCK), "no shim found for {STUCK}");
    let resume = Resume;
    let error = runtime
        .kill(STUCK)
        .await
        .expect_err("a call to a stopped shim cannot succeed");
    assert!(error.to_string().contains("timed out"), "{error}");

    runtime.kill(CRASHED).await.expect("crash the other task");
    tokio::time::timeout(Duration::from_secs(15), async {
        while runtime.status(CRASHED).await == Some(ContainerStatus::Running) {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("the killed task did not exit");

    // The pass that sees the crash also waits out the stuck task's calls.
    tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            supervisor.reconcile_once().await.unwrap();
            if runtime.status(CRASHED).await == Some(ContainerStatus::Running) {
                break;
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
    .await
    .expect("the crashed task was not restarted while a shim was stopped");

    drop(resume);
    for task_id in [STUCK, CRASHED] {
        if let Err(error) = runtime.stop(task_id).await {
            eprintln!("cleanup of {task_id}: {error}");
        }
    }
}
