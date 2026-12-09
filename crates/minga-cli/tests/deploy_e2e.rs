//! End-to-end test for `minga deploy` (roadmap Gate 2).
//!
//! Drives the real `minga` binary against a real `minga api` server: the
//! Compose file is translated, written through the Docker Engine API into
//! Raft, and the scheduler places the tasks — the same chain a live
//! cluster runs. Asserts on the state store, not on printed output.

use std::collections::BTreeMap;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use minga_bus::EventBus;
use minga_node::NodeIdentity;
use minga_state::types::ResourceSpec;
use minga_state::StateStore;

const COMPOSE: &str = r#"
services:
  web:
    image: nginx:1.27
    deploy:
      replicas: 2
  redis:
    image: redis:7
"#;

const COMPOSE_WITH_VOLUME: &str = r#"
services:
  db:
    image: postgres:16
    volumes:
      - data:/var/lib/postgresql/data
volumes:
  data:
"#;

/// Starts a state store, an API server, a registered node and the
/// scheduler loop. Returns the API base URL; the store inspects results.
async fn cluster() -> (Arc<StateStore>, String, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let store = Arc::new(
        StateStore::open(1, "127.0.0.1:0", dir.path(), BTreeMap::new())
            .await
            .unwrap(),
    );

    store
        .upsert_node(
            NodeIdentity {
                node_id: 1,
                tenant_id: "default".into(),
                address: "127.0.0.1:50051".to_string(),
                labels: Default::default(),
                capacity: ResourceSpec {
                    cpus: 8.0,
                    memory_bytes: 32 * 1024 * 1024 * 1024,
                    gpus: 0,
                },
                role: Default::default(),
                reserved_ports: Vec::new(),
                wg_public_key: None,
                wg_endpoint: None,
                join_token: None,
            }
            .cluster_node(),
        )
        .await
        .unwrap();

    let bus = minga_bus::MemoryBus::new();
    bus.refresh_tenant_lease("default", 1, b"registration")
        .await
        .unwrap();

    let scheduler = minga_scheduler::Scheduler::with_bus(store.clone(), bus.clone());
    tokio::spawn(async move { scheduler.run(Duration::from_millis(200)).await });

    let server =
        minga_api::ApiServer::start_with_bus_and_auth(store.clone(), bus, "127.0.0.1:0", None)
            .await
            .unwrap();
    let url = format!("http://{}", server.addr());
    (store, url, dir)
}

/// Runs `minga deploy` and returns (success, stdout+stderr).
fn run_deploy(compose: &str, stack: &str, api_url: &str, extra: &[&str]) -> (bool, String) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("compose.yaml");
    std::fs::write(&path, compose).unwrap();

    let mut args = vec![
        "deploy",
        "-c",
        path.to_str().unwrap(),
        stack,
        "--api-url",
        api_url,
        "--wait",
        "15",
    ];
    args.extend_from_slice(extra);

    // Every proxy variable points at a closed port, so each deploy also proves
    // the API token never goes through `HTTP_PROXY`/`ALL_PROXY`.
    let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let proxy = format!("http://{}", closed.local_addr().unwrap());
    drop(closed);
    let mut cmd = std::process::Command::new(env!("CARGO_BIN_EXE_minga"));
    cmd.args(&args).stdin(Stdio::null());
    for var in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        cmd.env(var, &proxy);
    }
    cmd.env_remove("NO_PROXY").env_remove("no_proxy");
    let output = cmd.output().expect("minga binary should run");
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    (output.status.success(), text)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deploy_lands_services_and_places_tasks() {
    let (store, url, _dir) = cluster().await;

    let (ok, out) = run_deploy(COMPOSE, "shop", &url, &[]);
    assert!(ok, "deploy should succeed:\n{out}");
    assert!(out.contains("[ok ] shop.web"));
    assert!(out.contains("[ok ] shop.redis"));
    assert!(
        out.contains("2/2 task(s) placed"),
        "report placement:\n{out}"
    );

    // Services and tasks reached Raft state.
    let services = store.list_services().await.unwrap();
    assert_eq!(services.len(), 2);
    let tasks = store.list_tasks().await.unwrap();
    assert_eq!(tasks.len(), 3, "web×2 + redis×1, got {tasks:?}");
    assert!(tasks.iter().all(|t| t.node_id == 1));

    // The default network was created.
    assert!(store.get_network("shop_default").await.unwrap().is_some());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn redeploy_is_idempotent() {
    let (store, url, _dir) = cluster().await;

    let (ok, _) = run_deploy(COMPOSE, "shop", &url, &[]);
    assert!(ok);
    let (ok, out) = run_deploy(COMPOSE, "shop", &url, &[]);
    assert!(ok, "redeploy should succeed:\n{out}");
    assert!(out.contains("service shop.web: updated"));

    // Still exactly one copy of each service.
    assert_eq!(store.list_services().await.unwrap().len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deploy_with_volumes_lands_and_mounts() {
    let (store, url, _dir) = cluster().await;

    let (ok, out) = run_deploy(COMPOSE_WITH_VOLUME, "datastack", &url, &[]);
    assert!(ok, "a stack with volumes deploys:\n{out}");

    // The mount reference reaches state: kind Volume, stack-prefixed id.
    let services = store.list_services().await.unwrap();
    let db = services
        .iter()
        .find(|s| s.id == "datastack.db")
        .expect("db service in state");
    assert_eq!(db.mounts.len(), 1);
    assert_eq!(db.mounts[0].kind, minga_state::types::MountKind::Volume);
    assert_eq!(db.mounts[0].source, "datastack_data");
    assert_eq!(db.mounts[0].target, "/var/lib/postgresql/data");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn deploy_keeps_restart_policy_and_agent_spec() {
    let (store, url, _dir) = cluster().await;

    // Both fields cross the Docker API on the way to Raft; neither may be
    // lost or reset to a default in that round trip.
    let compose = r#"
services:
  worker:
    image: busybox:1.36
    deploy:
      restart_policy:
        condition: on-failure
        delay: 5s
        max_attempts: 3
  researcher:
    x-minga-agent:
      module: /opt/minga/modules/researcher.wasm
      fuel_limit: 1000
      token_budget: 500
      capabilities:
        grants: [env, stdio]
        dirs:
          - host: /srv/datasets
            guest: /data
      env:
        MODEL: small
"#;
    let (ok, out) = run_deploy(compose, "mixed", &url, &[]);
    assert!(ok, "deploy should succeed:\n{out}");

    let worker = store.get_service("mixed.worker").await.unwrap().unwrap();
    assert_eq!(
        worker.restart_policy,
        minga_state::types::RestartPolicy {
            condition: minga_state::types::RestartCondition::OnFailure,
            delay_secs: 5,
            max_attempts: Some(3),
            window_secs: None,
        }
    );
    assert!(worker.agent.is_none());

    let researcher = store
        .get_service("mixed.researcher")
        .await
        .unwrap()
        .unwrap();
    let agent = researcher.agent.expect("agent spec reaches state");
    assert_eq!(agent.module_ref, "/opt/minga/modules/researcher.wasm");
    assert_eq!(agent.fuel_limit, Some(1000));
    assert_eq!(agent.token_budget, Some(500));
    assert!(agent
        .capabilities
        .grants
        .contains(&minga_state::types::AgentGrant::Env));
    assert!(agent
        .capabilities
        .grants
        .contains(&minga_state::types::AgentGrant::Stdio));
    assert_eq!(
        agent.capabilities.dirs,
        vec![minga_state::types::AgentDirGrant {
            host: "/srv/datasets".to_string(),
            guest: "/data".to_string(),
        }]
    );
    assert!(
        !researcher.labels.contains_key("minga.agent"),
        "the transport label is not a user label"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unplaceable_service_fails_the_deploy() {
    let (store, url, _dir) = cluster().await;

    // 64 CPUs on an 8-CPU node: rejected by the API's placeability check.
    let compose = r#"
services:
  huge:
    image: nginx:1.27
    deploy:
      resources:
        limits:
          cpus: "64"
"#;
    let (ok, out) = run_deploy(compose, "toobig", &url, &[]);
    assert!(!ok, "an unplaceable service must fail the deploy");
    assert!(out.contains("service cannot be placed"), "report:\n{out}");
    assert!(out.contains("[ERR] toobig.huge"), "report:\n{out}");
    assert!(store.list_services().await.unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unreachable_api_fails_with_a_clear_message() {
    // Nothing listens here.
    let (ok, out) = run_deploy(COMPOSE, "shop", "http://127.0.0.1:1", &[]);
    assert!(!ok);
    assert!(
        out.contains("cannot reach the Minga API"),
        "message:\n{out}"
    );
}
