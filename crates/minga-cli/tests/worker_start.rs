//! Issue #419: the built `minga worker` must get past its own start checks.

use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

#[test]
fn worker_without_manager_settings_reaches_the_bus() {
    let bus = TcpListener::bind("127.0.0.1:0").unwrap();
    bus.set_nonblocking(true).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut worker = Command::new(env!("CARGO_BIN_EXE_minga"))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap_or_default())
        .current_dir(dir.path())
        .args(["worker", "--node-id", "9", "--runtime", "mock"])
        // A reserved range: the default may overlap a route of the test host.
        .args(["--overlay-supernet", "240.0.0.0/16"])
        .args([
            "--nats-url",
            &format!("nats://{}", bus.local_addr().unwrap()),
        ])
        .arg("--data-dir")
        .arg(dir.path().join("data"))
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("minga binary should run");

    let deadline = Instant::now() + Duration::from_secs(30);
    let connected = loop {
        if bus.accept().is_ok() {
            break true;
        }
        if worker.try_wait().unwrap().is_some() || Instant::now() > deadline {
            break false;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let _ = worker.kill();
    let output = worker.wait_with_output().unwrap();
    assert!(
        connected,
        "worker never contacted the bus: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}
