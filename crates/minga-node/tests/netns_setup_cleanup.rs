//! Failed task setup must leave nothing behind (issue #258).
//!
//! Own test binary: teardown inspects the task's namespace, veth, DNAT
//! rules and state files, so it must not overlap names other netns tests
//! create.
//!
//! - a start that fails after `setup_task` (the `teardown_task` call
//!   `prepare_network` now makes on every error) leaves no namespace,
//!   veth or iptables rule;
//! - a setup that fails after the host-mode DNAT rules were added (the
//!   state file is written first, so teardown can find them) leaves no
//!   DNAT rule, namespace, veth or state file.
//!
//! Needs root, iproute2 and iptables. Skips when it cannot run, unless
//! `MINGA_REQUIRE_NETNS` is set (CI sets it).
//! To run: `sudo -E env "PATH=$PATH" cargo test -p minga-node --test netns_setup_cleanup`

#![cfg(target_os = "linux")]

use std::process::Command;

use minga_net::Cidr;
use minga_node::netns::{bridge_name, NetworkSetup, TaskNetAttachment};
use minga_state::types::{PortMapping, PortMode};

const NETWORK_A: &str = "netns_cleanup_a";
const NETWORK_B: &str = "netns_cleanup_b";
const TASK_A: &str = "cleanup-a";
const TASK_B: &str = "cleanup-b";
const IP_A: &str = "10.233.7.10";
const IP_B: &str = "10.233.7.11";
const PUBLISHED_A: u16 = 18097;
const PUBLISHED_B: u16 = 18098;
const TARGET: u16 = 8080;

fn sh(program: &str, args: &[&str]) -> Result<String, String> {
    let out = Command::new(program)
        .args(args)
        .output()
        .map_err(|e| format!("{program}: {e}"))?;
    if out.status.success() {
        Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
    } else {
        Err(format!(
            "{program} {} failed: {}",
            args.join(" "),
            String::from_utf8_lossy(&out.stderr).trim()
        ))
    }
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

/// Returns false (skipping the test) when the host cannot run it.
fn require_netns() -> bool {
    match unavailable() {
        None => true,
        Some(why) => {
            assert!(
                std::env::var_os("MINGA_REQUIRE_NETNS").is_none(),
                "required netns test cannot run: {why}"
            );
            eprintln!("SKIP: {why}");
            false
        }
    }
}

fn attach(network: &str, ip: &str) -> Vec<TaskNetAttachment> {
    vec![TaskNetAttachment {
        network_id: network.into(),
        ip: ip.parse().unwrap(),
        subnet: Cidr::parse("10.233.7.0/24").unwrap(),
    }]
}

fn host_port(published: u16) -> Vec<PortMapping> {
    vec![PortMapping {
        host_ip: None,
        target: TARGET,
        published: Some(published),
        protocol: "tcp".into(),
        mode: PortMode::Host,
    }]
}

fn namespace_exists(ns: &str) -> bool {
    sh("ip", &["netns", "list"])
        .map(|out| out.lines().any(|l| l.split_whitespace().next() == Some(ns)))
        .unwrap_or(false)
}

/// Host-side veths currently enslaved to the network's bridge.
fn bridge_veths(network: &str) -> Vec<String> {
    let br = bridge_name(network);
    sh("ip", &["-o", "link", "show", "master", &br])
        .map(|out| {
            out.lines()
                .filter_map(|l| l.split_whitespace().nth(1))
                .map(|n| n.trim_end_matches(':').to_string())
                .collect()
        })
        .unwrap_or_default()
}

/// `iptables -t nat -S` rules that DNAT to the task's address.
fn dnat_rules_to(ip: &str) -> Vec<String> {
    sh("iptables", &["-w", "5", "-t", "nat", "-S"])
        .map(|out| {
            out.lines()
                .filter(|l| l.contains(&format!("--to-destination {ip}:")))
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

/// A start that fails after `setup_task` must leave no namespace, veth or
/// rule: `prepare_network` tears the network down on every error after
/// `setup_task`.
#[tokio::test]
async fn start_failing_after_setup_task_leaves_no_namespace_veth_or_rule() {
    if !require_netns() {
        return;
    }
    let state_dir = tempfile::tempdir().unwrap();
    let setup = NetworkSetup::new(state_dir.path());
    let ns = format!("minga-{TASK_A}");

    setup
        .setup_task(
            TASK_A,
            &attach(NETWORK_A, IP_A),
            &host_port(PUBLISHED_A),
            &[],
        )
        .await
        .expect("setup_task must succeed");
    assert!(namespace_exists(&ns), "setup must create the namespace");
    assert_eq!(
        bridge_veths(NETWORK_A).len(),
        1,
        "setup must create one host veth"
    );
    assert!(
        !dnat_rules_to(IP_A).is_empty(),
        "setup must install the host-mode DNAT rules"
    );

    // The failure path after setup_task: teardown_task.
    setup
        .teardown_task(TASK_A)
        .await
        .expect("teardown must succeed");

    assert!(
        !namespace_exists(&ns),
        "namespace left behind after the failed start"
    );
    assert!(
        bridge_veths(NETWORK_A).is_empty(),
        "veth left behind after the failed start: {:?}",
        bridge_veths(NETWORK_A)
    );
    assert!(
        dnat_rules_to(IP_A).is_empty(),
        "DNAT rules left behind after the failed start: {:?}",
        dnat_rules_to(IP_A)
    );
    assert!(
        !state_dir.path().join(format!("{ns}.json")).exists(),
        "state file left behind after the failed start"
    );
}

/// A setup that fails after the host-mode DNAT rules were added (here: the
/// resolv.conf write fails, as on a full disk) must still remove those
/// rules: the state file is written before any rule, so the setup's own
/// teardown can find them.
#[tokio::test]
async fn failed_setup_removes_the_host_mode_dnat_rules_it_added() {
    if !require_netns() {
        return;
    }
    let state_dir = tempfile::tempdir().unwrap();
    let ns = format!("minga-{TASK_B}");
    // A directory at the resolv.conf path makes the write fail after the
    // DNAT rules were installed.
    let blocker = state_dir.path().join(format!("{ns}.resolv.conf"));
    std::fs::create_dir(&blocker).unwrap();
    let setup = NetworkSetup::new(state_dir.path());

    let result = setup
        .setup_task(
            TASK_B,
            &attach(NETWORK_B, IP_B),
            &host_port(PUBLISHED_B),
            &[],
        )
        .await;
    assert!(
        result.is_err(),
        "setup must fail when resolv.conf cannot be written"
    );
    let _ = std::fs::remove_dir(&blocker);

    assert!(
        dnat_rules_to(IP_B).is_empty(),
        "DNAT rules from the failed start left behind: {:?}",
        dnat_rules_to(IP_B)
    );
    assert!(
        !namespace_exists(&ns),
        "namespace left behind after the failed setup"
    );
    assert!(
        bridge_veths(NETWORK_B).is_empty(),
        "veth left behind after the failed setup: {:?}",
        bridge_veths(NETWORK_B)
    );
    assert!(
        !state_dir.path().join(format!("{ns}.json")).exists(),
        "state file left behind after the failed setup"
    );
}
