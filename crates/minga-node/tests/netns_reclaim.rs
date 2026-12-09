//! Task namespaces without a state file at node start (issue #204).
//!
//! Own test binary: recovery looks at every `minga-*` namespace on the host,
//! so it must not overlap the namespaces other netns tests create.
//!
//! Needs root, iproute2 and iptables. Skips when it cannot run, unless
//! `MINGA_REQUIRE_NETNS` is set (CI sets it).
//! To run: `sudo -E env "PATH=$PATH" cargo test -p minga-node --test netns_reclaim`

#![cfg(target_os = "linux")]

use std::process::{Command, Stdio};

use minga_node::netns::NetworkSetup;

fn ip(args: &[&str]) -> bool {
    Command::new("ip")
        .args(args)
        .status()
        .is_ok_and(|status| status.success())
}

fn namespace_exists(name: &str) -> bool {
    let listed = Command::new("ip").args(["netns", "list"]).output().unwrap();
    String::from_utf8_lossy(&listed.stdout)
        .lines()
        .any(|line| line.split_whitespace().next() == Some(name))
}

fn chain_rules(chain: &str) -> String {
    let output = Command::new("iptables")
        .args(["-w", "5", "-t", "filter", "-S", chain])
        .output()
        .unwrap();
    String::from_utf8_lossy(&output.stdout).into_owned()
}

fn unavailable() -> Option<String> {
    // SAFETY: geteuid has no preconditions.
    if unsafe { libc::geteuid() } != 0 {
        return Some("not running as root".into());
    }
    for tool in ["ip", "iptables"] {
        if Command::new(tool).arg("-V").output().is_err() {
            return Some(format!("{tool} is not installed"));
        }
    }
    None
}

#[tokio::test]
async fn namespaces_without_state_are_removed_unless_a_process_runs_in_them() {
    if let Some(why) = unavailable() {
        assert!(
            std::env::var_os("MINGA_REQUIRE_NETNS").is_none(),
            "required netns test cannot run: {why}"
        );
        eprintln!("SKIP: {why}");
        return;
    }
    let (idle, busy) = ("minga-reclaim-idle", "minga-reclaim-busy");
    assert!(ip(&["netns", "add", idle]));
    assert!(ip(&["netns", "add", busy]));
    let mut holder = Command::new("ip")
        .args(["netns", "exec", busy, "sleep", "60"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    // `ip netns pids` sees the process once it has entered the namespace.
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let state = tempfile::tempdir().unwrap();
    let setup = NetworkSetup::new(state.path());

    // The occupied namespace is quarantined, not an error: recovery
    // completes and lifts the fail-closed block for every other task (#260).
    setup
        .reconcile_task_source_filters()
        .await
        .expect("recovery succeeds; the busy namespace is quarantined");
    assert_eq!(
        setup.quarantined_namespaces(),
        vec![busy.to_string()],
        "the busy namespace must be reported by name"
    );
    assert!(!namespace_exists(idle), "idle namespace was not removed");
    assert!(namespace_exists(busy), "busy namespace must be kept");
    let in_chain = chain_rules("MINGA_TASK_FAIL_CLOSED_IN");
    assert!(
        !in_chain.contains("minga-+"),
        "the blanket fail-closed drop must be lifted for the other tasks: {in_chain}"
    );

    let _ = holder.kill();
    let _ = holder.wait();
    setup
        .reconcile_task_source_filters()
        .await
        .expect("recovery succeeds once nothing runs in the namespace");
    assert!(!namespace_exists(busy), "freed namespace was not removed");
    assert!(
        setup.quarantined_namespaces().is_empty(),
        "quarantine is cleared once the namespace is reclaimed"
    );

    // No state directory at all takes the other recovery path.
    let nodir = "minga-reclaim-nodir";
    assert!(ip(&["netns", "add", nodir]));
    let missing = NetworkSetup::new(state.path().join("never-created"));
    missing.reconcile_task_source_filters().await.unwrap();
    assert!(!namespace_exists(nodir), "stale namespace was not removed");
}

#[tokio::test]
async fn a_quarantined_namespace_keeps_its_traffic_blocked() {
    if let Some(why) = unavailable() {
        assert!(
            std::env::var_os("MINGA_REQUIRE_NETNS").is_none(),
            "required netns test cannot run: {why}"
        );
        eprintln!("SKIP: {why}");
        return;
    }
    // A busy namespace wired to a bridge through a veth pair: quarantine
    // must drop its traffic on the host veth while the blanket rule is gone.
    let busy = "minga-reclaim-guarded";
    let bridge = "minga-rcbr0";
    let (host_veth, container_veth) = ("vrcbrh0", "vrcbrc0");
    assert!(ip(&["netns", "add", busy]));
    assert!(ip(&["link", "add", bridge, "type", "bridge"]));
    assert!(ip(&[
        "link",
        "add",
        host_veth,
        "type",
        "veth",
        "peer",
        "name",
        container_veth
    ]));
    assert!(ip(&["link", "set", host_veth, "master", bridge]));
    assert!(ip(&["link", "set", host_veth, "up"]));
    assert!(ip(&["link", "set", bridge, "up"]));
    assert!(ip(&["link", "set", container_veth, "netns", busy]));
    assert!(ip(&[
        "netns",
        "exec",
        busy,
        "link",
        "set",
        container_veth,
        "up"
    ]));
    let mut holder = Command::new("ip")
        .args(["netns", "exec", busy, "sleep", "60"])
        .stdout(Stdio::null())
        .spawn()
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;

    let state = tempfile::tempdir().unwrap();
    let setup = NetworkSetup::new(state.path());
    setup
        .reconcile_task_source_filters()
        .await
        .expect("recovery succeeds; the busy namespace is quarantined");
    assert_eq!(setup.quarantined_namespaces(), vec![busy.to_string()]);

    let in_chain = chain_rules("MINGA_TASK_FAIL_CLOSED_IN");
    let out_chain = chain_rules("MINGA_TASK_FAIL_CLOSED_OUT");
    assert!(
        !in_chain.contains("minga-+"),
        "blanket drop lifted: {in_chain}"
    );
    assert!(
        in_chain.contains(&format!("--physdev-in {host_veth}")),
        "quarantined namespace ingress must stay dropped: {in_chain}"
    );
    assert!(
        out_chain.contains(&format!("--physdev-out {host_veth}")),
        "quarantined namespace egress must stay dropped: {out_chain}"
    );

    let _ = holder.kill();
    let _ = holder.wait();
    assert!(ip(&["netns", "del", busy]));
    assert!(ip(&["link", "del", bridge]));
}

#[tokio::test]
async fn an_unreadable_state_file_quarantines_only_its_namespace() {
    if let Some(why) = unavailable() {
        assert!(
            std::env::var_os("MINGA_REQUIRE_NETNS").is_none(),
            "required netns test cannot run: {why}"
        );
        eprintln!("SKIP: {why}");
        return;
    }
    // One tracked namespace with a corrupt state file must not block the
    // recovery of another tracked namespace (#260).
    let good = "minga-reclaim-good";
    let bad = "minga-reclaim-badstate";
    assert!(ip(&["netns", "add", good]));
    assert!(ip(&["netns", "add", bad]));
    let state = tempfile::tempdir().unwrap();
    std::fs::write(
        state.path().join(format!("{good}.json")),
        r#"{"ips":[],"veths":[],"ports":[]}"#,
    )
    .unwrap();
    std::fs::write(state.path().join(format!("{bad}.json")), b"{not json").unwrap();

    let setup = NetworkSetup::new(state.path());
    setup
        .reconcile_task_source_filters()
        .await
        .expect("one bad state file must not fail the whole pass");
    assert_eq!(
        setup.quarantined_namespaces(),
        vec![bad.to_string()],
        "only the unreadable namespace is quarantined"
    );
    assert!(
        namespace_exists(good),
        "the good namespace is recovered in place"
    );
    assert!(
        namespace_exists(bad),
        "the bad namespace is kept, not torn down"
    );
    let in_chain = chain_rules("MINGA_TASK_FAIL_CLOSED_IN");
    assert!(
        !in_chain.contains("minga-+"),
        "the blanket fail-closed drop must be lifted for the good task: {in_chain}"
    );

    assert!(ip(&["netns", "del", good]));
    assert!(ip(&["netns", "del", bad]));
}

#[tokio::test]
async fn preflight_accepts_this_kernel_and_leaves_no_scratch_chain() {
    if unavailable().is_some() {
        return;
    }
    minga_node::netns::preflight_netfilter().await.unwrap();
    for table in ["filter", "nat"] {
        let listed = Command::new("iptables")
            .args(["-w", "5", "-t", table, "-S", "MINGA_PREFLIGHT"])
            .output()
            .unwrap();
        assert!(!listed.status.success(), "scratch chain left in {table}");
    }
}
