//! Integration tests for ContainerdRuntime.
//!
//! These tests require a running containerd daemon. They skip gracefully
//! if containerd is not available (e.g. on macOS dev machines or CI
//! without containerd).
//!
//! To run: ensure containerd is running, then:
//!   cargo test --test containerd -- --nocapture

use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use minga_node::{ContainerStatus, ContainerdRuntime, Runtime};
use minga_state::types::{ResourceSpec, TaskSpec};

/// Every test here shares the `minga` namespace, and a supervisor's first pass
/// stops every container it was not assigned. A test that runs containers holds
/// this shared; a test that runs a supervisor holds it exclusively.
static NAMESPACE: tokio::sync::RwLock<()> = tokio::sync::RwLock::const_new(());

/// Check if containerd is available at a custom socket (from env).
fn socket_path() -> String {
    std::env::var("MINGA_CONTAINERD_SOCKET")
        .unwrap_or_else(|_| "/run/containerd/containerd.sock".to_string())
}

fn containerd_available_at(path: &str) -> bool {
    let exists = Path::new(path).exists();
    assert!(
        exists || std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
        "required containerd socket is absent: {path}"
    );
    exists
}

fn test_spec(image: &str) -> TaskSpec {
    TaskSpec {
        image: image.to_string(),
        env: HashMap::from([("TEST_VAR".to_string(), "hello".to_string())]),
        ports: vec![],
        resources: ResourceSpec::default(),
        ..Default::default()
    }
}

#[tokio::test]
async fn containerd_start_list_status_stop() {
    let _namespace = NAMESPACE.read().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }

    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };

    // The image must be available (or pullable) in the `minga` namespace.
    //
    // Redis is used because its default command is a long-running server:
    // BusyBox's default command is `sh`, which exits immediately when stdin
    // is closed, so a BusyBox container can never be observed in the
    // Running state. Redis is also the image the reference production
    // stack runs.
    let spec = test_spec("docker.io/library/redis:8.10.2-alpine");
    let task_id = "minga-test-redis-001".to_string();

    // Start the container.
    let container_id = runtime
        .start(&task_id, &spec)
        .await
        .expect("failed to start container");
    assert_eq!(container_id, task_id);

    // List should include our container.
    let containers = runtime.list().await;
    assert!(
        containers.iter().any(|c| c.id == container_id),
        "list should include started container"
    );

    // Status should be Running.
    let status = runtime.status(&container_id).await;
    assert_eq!(status, Some(ContainerStatus::Running));

    // Stop the container.
    runtime
        .stop(&container_id)
        .await
        .expect("failed to stop container");

    // Status should be None (container deleted).
    let status = runtime.status(&container_id).await;
    assert_eq!(status, None, "container should be gone after stop");
}

#[tokio::test]
async fn missing_image_fails_after_pull_attempt() {
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }
    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let spec = test_spec("docker.io/library/minga-nonexistent-image:never");
    let err = runtime
        .start(&"minga-missing-image-probe".to_string(), &spec)
        .await
        .expect_err("missing image must fail closed");
    let msg = err.to_string();
    assert!(
        msg.contains("pull docker.io/library/minga-nonexistent-image:never")
            || msg.contains("still missing"),
        "should report pull failure or missing image: {msg}"
    );
}

/// A failed pull must be reported before any network is set up. The runtime
/// here has no node networking, so a task with IPs fails on that first if the
/// network is prepared ahead of the pull.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn pull_failure_comes_before_network_setup() {
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }
    let Ok(runtime) = ContainerdRuntime::connect(&socket).await else {
        eprintln!("SKIP: cannot connect to containerd");
        return;
    };
    let mut spec = test_spec("docker.io/library/minga-nonexistent-image:never");
    spec.ips = HashMap::from([("net".to_string(), "10.99.0.2".to_string())]);
    let err = runtime
        .start(&"minga-pull-failure-probe".to_string(), &spec)
        .await
        .expect_err("missing image must fail closed");
    let msg = err.to_string();
    assert!(
        !msg.contains("networking is not configured"),
        "the network must not be prepared before the image is pulled: {msg}"
    );
}

#[tokio::test]
async fn containerd_stop_nonexistent_is_graceful() {
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }

    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };

    // Stopping a container that doesn't exist should not panic.
    // It may return an error (which is fine) or succeed silently.
    let result = runtime.stop("nonexistent-container-id").await;
    // We don't assert on the result — the point is it doesn't panic.
    eprintln!("stop nonexistent result: {result:?}");
}

#[tokio::test]
async fn containerd_list_empty_when_no_containers() {
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }

    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };

    // List should work even if there are no Minga containers.
    let containers = runtime.list().await;
    // Should not panic; may be empty or contain other containers.
    eprintln!("list returned {} containers", containers.len());
}

#[tokio::test]
async fn containerd_logs_capture_stdout_and_stderr() {
    let _namespace = NAMESPACE.read().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }

    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let logs_dir = tempfile::tempdir().unwrap();
    let runtime = runtime.with_logs_dir(logs_dir.path());

    let task_id = "minga-test-logs-001".to_string();
    let spec = minga_state::types::TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        command: vec![
            "sh".to_string(),
            "-c".to_string(),
            "echo out-line-001; echo err-line-002 >&2; sleep 30".to_string(),
        ],
        ..Default::default()
    };

    runtime
        .start(&task_id, &spec)
        .await
        .expect("failed to start log container");

    // The FIFO reader drains asynchronously; give it a moment.
    let mut chunks = Vec::new();
    for _ in 0..20 {
        chunks = runtime.logs(&task_id, 0).await;
        if chunks.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }

    let stdout: Vec<&[u8]> = chunks
        .iter()
        .filter(|c| c.stream == minga_node::runtime::LogStream::Stdout)
        .map(|c| c.data.as_slice())
        .collect();
    let stderr: Vec<&[u8]> = chunks
        .iter()
        .filter(|c| c.stream == minga_node::runtime::LogStream::Stderr)
        .map(|c| c.data.as_slice())
        .collect();
    assert!(
        stdout
            .iter()
            .any(|c| c.windows(12).any(|w| w == b"out-line-001")),
        "stdout must contain the marker line, got {stdout:?}"
    );
    assert!(
        stderr
            .iter()
            .any(|c| c.windows(12).any(|w| w == b"err-line-002")),
        "stderr must contain the marker line, got {stderr:?}"
    );

    runtime
        .stop(&task_id)
        .await
        .expect("failed to stop log container");

    // Reader and FIFOs are cleaned up on stop.
    assert!(
        !logs_dir
            .path()
            .join(format!("{task_id}.stdout.fifo"))
            .exists(),
        "FIFO must be removed on stop"
    );
}

/// A root task cannot write host-global kernel knobs or read kernel memory:
/// /proc/sys is read-only and /proc/kcore is masked. Checked with `test`
/// only, so a regression never writes the CI host's core_pattern.
#[tokio::test]
async fn containerd_kernel_paths_are_masked_and_read_only() {
    let _namespace = NAMESPACE.read().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }
    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let logs_dir = tempfile::tempdir().unwrap();
    let runtime = runtime.with_logs_dir(logs_dir.path());

    let task_id = "minga-test-kernel-paths-001".to_string();
    let spec = minga_state::types::TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        command: vec![
            "sh".to_string(),
            "-c".to_string(),
            // busybox `test -w` is always true for root, so read the mount flags instead.
            "if grep -qE '^[^ ]+ /proc/sys [^ ]+ ro[, ]' /proc/self/mounts; then echo sys-protected; else echo sys-writable; fi; \
             if test -s /proc/kcore; then echo kcore-visible; else echo kcore-masked; fi; sleep 30"
                .to_string(),
        ],
        ..Default::default()
    };
    runtime
        .start(&task_id, &spec)
        .await
        .expect("failed to start container");

    let mut out = String::new();
    for _ in 0..20 {
        out = runtime
            .logs(&task_id, 0)
            .await
            .iter()
            .filter(|c| c.stream == minga_node::runtime::LogStream::Stdout)
            .map(|c| String::from_utf8_lossy(&c.data).into_owned())
            .collect();
        if out.contains("kcore-") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    runtime
        .stop(&task_id)
        .await
        .expect("failed to stop container");
    assert!(
        out.contains("sys-protected"),
        "/proc/sys must be read-only: {out:?}"
    );
    assert!(
        out.contains("kcore-masked"),
        "/proc/kcore must be masked: {out:?}"
    );
}

/// The default process limit reaches the running task's cgroup.
#[tokio::test]
async fn containerd_task_has_a_pids_limit() {
    let _namespace = NAMESPACE.read().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }
    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let logs_dir = tempfile::tempdir().unwrap();
    let runtime = runtime.with_logs_dir(logs_dir.path());

    let task_id = "minga-test-pids-001".to_string();
    let spec = minga_state::types::TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        command: vec![
            "sh".to_string(),
            "-c".to_string(),
            // cgroup v2, else the v1 pids controller.
            "echo pids-max=$(cat /sys/fs/cgroup/pids.max 2>/dev/null || cat /sys/fs/cgroup/pids/pids.max); sleep 30"
                .to_string(),
        ],
        ..Default::default()
    };
    runtime
        .start(&task_id, &spec)
        .await
        .expect("failed to start container");

    let mut out = String::new();
    for _ in 0..20 {
        out = runtime
            .logs(&task_id, 0)
            .await
            .iter()
            .filter(|c| c.stream == minga_node::runtime::LogStream::Stdout)
            .map(|c| String::from_utf8_lossy(&c.data).into_owned())
            .collect();
        if out.contains('\n') {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    runtime
        .stop(&task_id)
        .await
        .expect("failed to stop container");
    assert_eq!(out.trim(), "pids-max=4096");
}

/// Every task runs under the default seccomp profile: the filter is loaded
/// (Seccomp: 2 in /proc/self/status) and a syscall the profile denies fails,
/// while the ordinary busybox image itself starts fine under the filter.
#[tokio::test]
async fn containerd_seccomp_profile_is_enforced() {
    let _namespace = NAMESPACE.read().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }
    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let logs_dir = tempfile::tempdir().unwrap();
    let runtime = runtime.with_logs_dir(logs_dir.path());

    let task_id = "minga-test-seccomp-001".to_string();
    let spec = minga_state::types::TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        command: vec![
            "sh".to_string(),
            "-c".to_string(),
            // Seccomp: 2 = filter mode. `mount` is only allowed with
            // CAP_SYS_ADMIN, which the default profile/caps withhold, so the
            // syscall must fail; without any filter the container would run
            // unfiltered (Seccomp: 0).
            "grep -E '^Seccomp' /proc/self/status; mount -t tmpfs none /mnt 2>&1; echo mount_rc=$?; sleep 30"
                .to_string(),
        ],
        ..Default::default()
    };
    runtime
        .start(&task_id, &spec)
        .await
        .expect("failed to start container");

    let mut out = String::new();
    for _ in 0..20 {
        out = runtime
            .logs(&task_id, 0)
            .await
            .iter()
            .filter(|c| c.stream == minga_node::runtime::LogStream::Stdout)
            .map(|c| String::from_utf8_lossy(&c.data).into_owned())
            .collect();
        if out.contains("mount_rc=") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    runtime
        .stop(&task_id)
        .await
        .expect("failed to stop container");
    let seccomp_line = out
        .lines()
        .find(|l| l.starts_with("Seccomp:"))
        .unwrap_or_default();
    assert!(
        seccomp_line.ends_with('2'),
        "seccomp filter must be active (Seccomp: 2): {out:?}"
    );
    assert!(
        out.contains("mount_rc=") && !out.contains("mount_rc=0"),
        "denied syscall must fail inside the task: {out:?}"
    );
}

/// A named `user:` resolves against the image's own /etc/passwd and
/// /etc/group (BusyBox: user `nobody` is 65534, group `root` is 0).
#[tokio::test]
async fn containerd_named_user_resolves_from_the_image() {
    let _namespace = NAMESPACE.read().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }
    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let logs_dir = tempfile::tempdir().unwrap();
    let runtime = runtime.with_logs_dir(logs_dir.path());

    // Starts a busybox task as `user`, returning its `id` and `id -G` output.
    let run = |task_id: &'static str, user: &'static str| {
        let runtime = &runtime;
        async move {
            let task_id = task_id.to_string();
            let spec = TaskSpec {
                image: "docker.io/library/busybox:latest".to_string(),
                user: Some(user.to_string()),
                command: vec![
                    "sh".into(),
                    "-c".into(),
                    "id; echo G=$(id -G); sleep 30".into(),
                ],
                ..Default::default()
            };
            runtime
                .start(&task_id, &spec)
                .await
                .expect("a user from the image's passwd must start");
            let mut out = Vec::new();
            for _ in 0..20 {
                out = runtime
                    .logs(&task_id, 0)
                    .await
                    .into_iter()
                    .flat_map(|c| c.data)
                    .collect();
                if out.windows(2).any(|w| w == b"G=") && out.ends_with(b"\n") {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            }
            runtime.stop(&task_id).await.expect("stop");
            String::from_utf8_lossy(&out).into_owned()
        }
    };

    let out = run("minga-test-named-user-001", "nobody:root").await;
    assert!(
        out.contains("uid=65534") && out.contains("gid=0"),
        "process must run as nobody:root, got {out:?}"
    );

    // A named user is a member of the image's groups: busybox lists root
    // in `wheel` (gid 10), which must be a supplementary group.
    let out = run("minga-test-named-user-003", "root").await;
    assert!(out.contains("G=0 10"), "root must be in wheel, got {out:?}");

    // A numeric uid in the image's passwd takes its primary group, not 0.
    let out = run("minga-test-named-user-004", "65534").await;
    assert!(
        out.contains("uid=65534") && out.contains("gid=65534"),
        "a listed uid must run with its primary gid, got {out:?}"
    );

    // An unknown name fails the start and rolls its snapshot back.
    let unknown = TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        user: Some("no-such-user".to_string()),
        ..Default::default()
    };
    let error = runtime
        .start(&"minga-test-named-user-002".to_string(), &unknown)
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("no user `no-such-user`"),
        "{error}"
    );
}

/// AC3 — supervisor restart: output written after a restart reaches the stream.
///
/// Real restart path: a NEW `ContainerdRuntime` instance adopts an already-running
/// container by calling `open_log_fifos`. The original instance's `log_readers`
/// guard does NOT fire because the new instance has empty state. This is exactly
/// what `recover_running_containers` does on a node restart.
///
/// Steps:
/// 1. Start a container on `runtime` (first instance); wait for initial output.
/// 2. Create `runtime2` — a fresh `ContainerdRuntime::connect()` with the SAME
///    `logs_dir`. Its `log_readers` map is empty, so the guard cannot fire.
/// 3. Call `runtime2.open_log_fifos(&container_id)` — this is the restart path.
/// 4. Assert that subsequent output arrives in `runtime2.logs()`.
///
/// **Red-first evidence:** without the production `open_log_fifos` implementation
/// (or with the old same-instance call) `runtime2`'s ring stays empty and
/// `saw_after` never fires — the assert at the bottom of this function fails.
///
/// This test requires containerd and skips on macOS or CI without the daemon.
/// `MINGA_REQUIRE_CONTAINERD=1` turns the skip into a hard failure.
#[tokio::test]
async fn supervisor_restart_adopted_container_logs_reach_stream_ac3() {
    let _namespace = NAMESPACE.read().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }

    // --- First instance: start the container and confirm initial output ---
    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let logs_dir = tempfile::tempdir().unwrap();
    let runtime = runtime.with_logs_dir(logs_dir.path());

    // Start a container that writes a "before" marker then keeps writing "after" lines.
    let task_id = "minga-ac3-restart-logs-002".to_string();
    let spec = minga_state::types::TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        command: vec![
            "sh".to_string(),
            "-c".to_string(),
            // Write a "before" marker, then keep emitting "after" lines.
            "echo before-restart; while true; do echo after-restart; sleep 0.1; done".to_string(),
        ],
        ..Default::default()
    };

    runtime
        .start(&task_id, &spec)
        .await
        .expect("failed to start AC3 container");

    let container_id = task_id.clone();

    // Wait for the "before-restart" line from the first instance.
    let mut saw_before = false;
    for _ in 0..40 {
        let chunks = runtime.logs(&container_id, 0).await;
        let all: String = chunks
            .iter()
            .flat_map(|c| std::str::from_utf8(&c.data).unwrap_or("").chars())
            .collect();
        if all.contains("before-restart") {
            saw_before = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        saw_before,
        "initial output must arrive before simulating restart"
    );
    // --- Simulate supervisor restart ---
    //
    // A real restart means the old process is gone: its reader tasks are dead,
    // the FIFOs survive on disk, and the new process re-opens them.  We model
    // that here by calling `close_log_readers` on `runtime` BEFORE creating
    // `runtime2`.  After this call, no task is reading the FIFOs, so every
    // byte emitted by the container goes exclusively to `runtime2`'s reader.
    //
    // Red-first evidence: if `runtime2.open_log_fifos()` is commented out,
    // `runtime2.log_rings` has no entry and `logs()` returns empty — the
    // `saw_after` assert below fails.  If `close_log_readers` is omitted and
    // `runtime`'s reader is still alive it may consume the bytes first, making
    // the assertion non-deterministic; with the call the assertion is structural.
    runtime.close_log_readers(&container_id).await;

    // Allow any in-flight FIFO reads from the old reader to drain before the
    // new reader opens.  One yield is enough; the abort is cooperative.
    tokio::task::yield_now().await;

    // Create a second ContainerdRuntime with the same logs_dir; its log_readers
    // map is empty (fresh Arc).
    let runtime2 = ContainerdRuntime::connect(&socket)
        .await
        .expect("second runtime connect failed");
    let runtime2 = runtime2.with_logs_dir(logs_dir.path());

    // open_log_fifos on the new instance — mirrors recover_running_containers.
    runtime2.open_log_fifos(&container_id).await;

    // Output written after re-open must arrive in runtime2's log ring.
    // (runtime2 has no log ring for this container until open_log_fifos runs.)
    let mut saw_after = false;
    for _ in 0..40 {
        let chunks = runtime2.logs(&container_id, 0).await;
        let all: String = chunks
            .iter()
            .flat_map(|c| std::str::from_utf8(&c.data).unwrap_or("").chars())
            .collect();
        if all.contains("after-restart") {
            saw_after = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        saw_after,
        "output written after supervisor restart must reach the log stream via the new runtime instance"
    );

    // Cleanup: either instance can stop the container (both talk to the same
    // containerd daemon); use runtime2 since runtime no longer owns readers.
    runtime2
        .stop(&container_id)
        .await
        .expect("failed to stop AC3 container");
}

/// AC1 — a fast-crashing task's last output reaches the retained log stream.
///
/// A container writes a marker line to stderr and exits immediately. The
/// supervisor's `reconcile_once` tick detects the termination, drains the
/// ring before tearing down the log path, and publishes the entry to the bus.
/// The marker must be in `tenant_log_history` after that tick.
///
/// Requires a running containerd daemon. Skips gracefully when absent.
/// Set `MINGA_REQUIRE_CONTAINERD=1` to turn the skip into a hard failure (CI).
#[tokio::test]
async fn supervisor_fast_crash_drains_last_output_before_teardown_ac1() {
    use minga_bus::{subjects, EventBus, MemoryBus, TaskActualState, TaskStatusReport};
    use minga_node::Supervisor;
    use minga_state::types::{NodeId, TaskAssignment, TaskSpec, DEFAULT_TENANT_ID};
    use std::sync::Arc;

    let _namespace = NAMESPACE.write().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }

    let runtime = match ContainerdRuntime::connect(&socket).await {
        Ok(rt) => rt,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let logs_dir = tempfile::tempdir().unwrap();
    let runtime = runtime.with_logs_dir(logs_dir.path());
    let runtime: Arc<dyn minga_node::Runtime> = Arc::new(runtime);

    let bus = MemoryBus::new();
    let node_id: NodeId = 196_u64;
    let supervisor = Supervisor::with_bus(runtime.clone(), bus.clone(), node_id);

    // Write an assignment so reconcile_once starts the container.
    let task_id = "minga-ac1-fast-crash-drain-001".to_string();
    let spec = TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        command: vec![
            "sh".to_string(),
            "-c".to_string(),
            // Write to stderr and exit immediately.
            "echo crash-marker-ac1 >&2".to_string(),
        ],
        // restart_policy defaults to RestartCondition::None — task stops, never restarts.
        ..Default::default()
    };
    let assignment = TaskAssignment {
        task_id: task_id.clone(),
        service_id: "test.ac1".to_string(),
        service_name: "ac1".to_string(),
        stack: "test".to_string(),
        node_id,
        spec: spec.clone(),
        networks: Vec::new(),
    };
    let encoded = minga_state::codec::encode_wire(&assignment).unwrap();
    bus.put_assignment(
        &subjects::kv_assignment_task(DEFAULT_TENANT_ID, node_id, &task_id),
        &encoded,
    )
    .await
    .unwrap();

    // The first pass starts the container. The task exits at once, so that same
    // pass or a later one sees the exit, drains the ring, publishes the log
    // entry, tears down the log path and marks the task stopped.
    let status_key = subjects::kv_node_task_status(node_id, &task_id);
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        supervisor.reconcile_once().await.unwrap();
        let bytes = bus
            .get_tenant_status(DEFAULT_TENANT_ID, &status_key)
            .await
            .unwrap()
            .expect("a pass must report the assigned task");
        let report = TaskStatusReport::from_bytes(&bytes).unwrap();
        // A failed start counts a restart, even with restart policy `none`.
        assert_eq!(report.restarts, 0, "the first start failed: {report:?}");
        // A task that exited reports Stopped; one reaped from containerd
        // before the pass read it reports Failed with the missing-task
        // reason. Both are terminal, and both must end this loop.
        if matches!(
            report.state,
            TaskActualState::Stopped | TaskActualState::Failed
        ) {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "task did not stop within 15 s: {report:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The marker written to stderr must be in the retained log history.
    let history = bus
        .tenant_log_history(DEFAULT_TENANT_ID, &task_id, 0)
        .await
        .expect("tenant_log_history failed");

    let combined: String = history
        .iter()
        .flat_map(|e| std::str::from_utf8(&e.data).unwrap_or("").chars())
        .collect();

    assert!(
        combined.contains("crash-marker-ac1"),
        "last output of fast-crashing task must reach the retained log stream; got: {combined:?}"
    );
}

/// #239 — a task deleted from containerd (`ctr task kill` + `ctr task
/// delete`) is a definite gone state: the supervisor must report it Failed
/// with a reason and restart it per its policy, not leave it Running.
///
/// Requires a running containerd daemon. Skips gracefully when absent.
/// Set `MINGA_REQUIRE_CONTAINERD=1` to turn the skip into a hard failure (CI).
#[tokio::test]
async fn task_deleted_from_containerd_is_failed_and_restarted() {
    use minga_bus::{subjects, EventBus, MemoryBus, TaskActualState, TaskStatusReport};
    use minga_node::containerd::client::ContainerdClient;
    use minga_node::Supervisor;
    use minga_state::types::{
        NodeId, RestartCondition, RestartPolicy, TaskAssignment, TaskSpec, DEFAULT_TENANT_ID,
    };
    use std::sync::Arc;

    // A supervisor's first pass stops every container it was not assigned,
    // so this test holds the namespace exclusively.
    let _namespace = NAMESPACE.write().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }
    let mut client = match ContainerdClient::connect(socket.clone()).await {
        Ok(c) => c,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };
    let runtime = ContainerdRuntime::with_client(client.clone());
    let runtime: Arc<dyn minga_node::Runtime> = Arc::new(runtime);

    let bus = MemoryBus::new();
    let node_id: NodeId = 239_u64;
    let supervisor = Supervisor::with_bus(runtime.clone(), bus.clone(), node_id);

    let task_id = "minga-239-gone-task-001".to_string();
    let _ = runtime.stop(&task_id).await; // left over from an earlier run
    let spec = TaskSpec {
        image: "docker.io/library/busybox:latest".to_string(),
        command: vec!["sleep".to_string(), "3600".to_string()],
        restart_policy: RestartPolicy {
            condition: RestartCondition::Any,
            delay_secs: 1,
            max_attempts: None,
            window_secs: None,
        },
        ..Default::default()
    };
    let assignment = TaskAssignment {
        task_id: task_id.clone(),
        service_id: "test.gone".to_string(),
        service_name: "gone".to_string(),
        stack: "test".to_string(),
        node_id,
        spec: spec.clone(),
        networks: Vec::new(),
    };
    let encoded = minga_state::codec::encode_wire(&assignment).unwrap();
    bus.put_assignment(
        &subjects::kv_assignment_task(DEFAULT_TENANT_ID, node_id, &task_id),
        &encoded,
    )
    .await
    .unwrap();

    let status_key = subjects::kv_node_task_status(node_id, &task_id);
    async fn read_report(
        bus: &MemoryBus,
        status_key: &str,
        task_id: &str,
    ) -> Option<TaskStatusReport> {
        let bytes = bus
            .get_tenant_status(DEFAULT_TENANT_ID, status_key)
            .await
            .unwrap();
        bytes.map(|b| {
            let report = TaskStatusReport::from_bytes(&b).unwrap();
            assert_eq!(report.task_id, task_id);
            report
        })
    }

    // Passes until the assigned task is Running.
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        supervisor.reconcile_once().await.unwrap();
        let report = read_report(&bus, &status_key, &task_id)
            .await
            .expect("a pass must report the assigned task");
        if report.state == TaskActualState::Running {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "task did not start within 15 s: {report:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Delete the task from containerd, as an operator would with
    // `ctr -n minga task kill` + `ctr -n minga task delete`.
    let mut client = client;
    client.kill_task(&task_id, 9).await.expect("kill the task");
    // containerd refuses to delete a task that has not stopped yet.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match runtime.state(&task_id).await.unwrap() {
                Some(s) if s.status.is_terminated() => break,
                _ => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    })
    .await
    .expect("the killed task did not stop");
    client
        .delete_task(&task_id)
        .await
        .expect("delete the task from containerd");
    assert!(
        runtime.state(&task_id).await.unwrap().is_none(),
        "a deleted task must read as gone, not as an error"
    );

    // Within two supervisor passes the task must be reported with the
    // missing-task reason and restarted per its `always` policy.
    let mut saw_failure_reason = false;
    let deadline = std::time::Instant::now() + Duration::from_secs(15);
    loop {
        supervisor.reconcile_once().await.unwrap();
        let report = read_report(&bus, &status_key, &task_id)
            .await
            .expect("the task must stay reported");
        if report.last_error.as_deref() == Some("task missing from containerd") {
            saw_failure_reason = true;
        }
        if saw_failure_reason && report.restarts >= 1 && report.state == TaskActualState::Running {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "gone task was not failed and restarted within 15 s: {report:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let _ = runtime.stop(&task_id).await;
}

/// Pruning an unused image removes its record and frees its snapshots; a
/// protected or preloaded image survives until the flags allow its removal.
/// Requires containerd and skips without it (`MINGA_REQUIRE_CONTAINERD=1`
/// makes the skip a hard failure).
#[tokio::test]
async fn prune_removes_unused_image_and_frees_its_snapshots() {
    use minga_node::containerd::image::load_image;
    use minga_node::containerd::prune::{self, PruneOptions, PRELOADED_LABEL};
    use minga_node::containerd::{pull_image, ContainerdClient, DEFAULT_SNAPSHOTTER};

    // Exclusive: a real prune removes every unprotected image in the shared
    // `minga` namespace, so no other test may run containers meanwhile.
    let _namespace = NAMESPACE.write().await;
    let socket = socket_path();
    if !containerd_available_at(&socket) {
        eprintln!("SKIP: containerd not available at {socket}");
        return;
    }

    let mut client = match ContainerdClient::connect(socket.clone()).await {
        Ok(c) => c,
        Err(e) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_CONTAINERD").is_none(),
                "required containerd connection failed: {e}"
            );
            eprintln!("SKIP: cannot connect to containerd: {e}");
            return;
        }
    };

    // Images other suites preloaded into the shared namespace stay protected
    // in every prune below, so this test can only ever remove its own image and
    // never deletes a fixture another test needs.
    let image_ref = "docker.io/library/busybox:1.36.1";
    let others: Vec<String> = client
        .list_images()
        .await
        .expect("list images")
        .into_iter()
        .map(|i| i.name)
        .filter(|name| name != image_ref)
        .collect();
    let others_and_ours: Vec<String> = others
        .iter()
        .cloned()
        .chain([image_ref.to_string()])
        .collect();

    // Pull and unpack a unique image, the same path `minga image pull` uses.
    pull_image(&client, image_ref, DEFAULT_SNAPSHOTTER)
        .await
        .expect("pull busybox");
    let image = client
        .get_image(image_ref)
        .await
        .expect("get image")
        .expect("image present after pull");
    let config = load_image(&mut client, &image, DEFAULT_SNAPSHOTTER)
        .await
        .expect("load image config");
    assert!(
        client
            .stat_snapshot(DEFAULT_SNAPSHOTTER, &config.parent_snapshot)
            .await
            .expect("stat snapshot")
            .is_some(),
        "unpacked snapshot exists before prune"
    );

    // Preview (`remove: false`) lists the image but removes nothing.
    let opts = PruneOptions {
        remove: false,
        include_preloaded: false,
        protected: &[],
        snapshotter: DEFAULT_SNAPSHOTTER,
    };
    let report = prune::prune(&mut client, &opts)
        .await
        .expect("preview prune");
    assert!(
        report.removals().contains(&image_ref),
        "unused image is a removal candidate: {:?}",
        report.removals()
    );
    assert!(
        client.get_image(image_ref).await.unwrap().is_some(),
        "preview must not remove anything"
    );

    // A protected reference (service spec or task) keeps the image.
    let opts = PruneOptions {
        remove: true,
        include_preloaded: false,
        protected: &others_and_ours,
        snapshotter: DEFAULT_SNAPSHOTTER,
    };
    let report = prune::prune(&mut client, &opts)
        .await
        .expect("protected prune");
    assert!(
        report.removals().is_empty(),
        "protected image must not be pruned: {:?}",
        report.removals()
    );
    assert!(client.get_image(image_ref).await.unwrap().is_some());

    // A preloaded image is kept unless `include_preloaded` (`--all`) is set.
    client
        .update_image_labels(
            image_ref,
            std::collections::HashMap::from([(PRELOADED_LABEL.to_string(), "true".to_string())]),
        )
        .await
        .expect("label preloaded");
    let opts = PruneOptions {
        remove: true,
        include_preloaded: false,
        protected: &others,
        snapshotter: DEFAULT_SNAPSHOTTER,
    };
    let report = prune::prune(&mut client, &opts)
        .await
        .expect("preloaded prune");
    assert!(
        report.removals().is_empty(),
        "preloaded image kept without --all: {:?}",
        report.removals()
    );
    assert!(client.get_image(image_ref).await.unwrap().is_some());

    // With `--all` the unreferenced preloaded image is pruned, and its
    // snapshots are freed with it.
    let opts = PruneOptions {
        remove: true,
        include_preloaded: true,
        protected: &others,
        snapshotter: DEFAULT_SNAPSHOTTER,
    };
    let report = prune::prune(&mut client, &opts).await.expect("prune");
    assert!(
        report.removals().contains(&image_ref),
        "preloaded image pruned with --all: {:?}",
        report.removals()
    );
    assert!(
        client.get_image(image_ref).await.unwrap().is_none(),
        "image record gone after prune"
    );
    assert!(
        client
            .stat_snapshot(DEFAULT_SNAPSHOTTER, &config.parent_snapshot)
            .await
            .expect("stat snapshot")
            .is_none(),
        "pruning an image frees its snapshots"
    );
}
