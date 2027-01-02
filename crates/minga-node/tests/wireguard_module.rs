//! Issue #420: a node loads the WireGuard module its host has but did not load.
//!
//! Unloads a kernel module, so it runs only where `MINGA_REQUIRE_NETNS` is set.

#![cfg(target_os = "linux")]

use std::path::Path;
use std::process::Command;

fn run(program: &str, args: &[&str]) {
    let output = Command::new(program).args(args).output().unwrap();
    assert!(output.status.success(), "{program} {args:?}: {output:?}");
}

#[test]
fn ensure_interface_loads_the_wireguard_module() {
    if std::env::var_os("MINGA_REQUIRE_NETNS").is_none() {
        eprintln!("skipped: MINGA_REQUIRE_NETNS is not set");
        return;
    }
    if Path::new("/sys/module/wireguard").exists() {
        run("modprobe", &["-r", "wireguard"]);
    }
    let dir = tempfile::tempdir().unwrap();
    minga_node::load_or_generate_keypair(dir.path()).unwrap();

    let result =
        minga_node::ensure_wireguard_interface(&dir.path().join("wg.key"), 51820, 1420, 1, 1);

    assert!(result.is_ok(), "{result:?}");
    let interface = minga_net::wireguard::WG_INTERFACE_NAME;
    run("ip", &["link", "delete", "dev", interface]);
}
