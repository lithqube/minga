//! Integration tests for multi-node Raft clusters.
//!
//! These tests start up to 5 StateStore nodes on localhost with OS-assigned
//! ports, verify leader election, log replication, and leader failover.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::Path;
use std::time::Duration;

use minga_state::types::{
    ClusterNode, NodeStatus, ResourceSpec, Service, ServiceMode, Tenant, TenantQuotas,
};
use minga_state::{StateError, StateStore};
use redb::{ReadableTable, TableDefinition};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Upper bound for any wait in this file, so a broken cluster fails instead of hanging.
const WAIT: Duration = Duration::from_secs(30);

/// Returns `N` distinct free localhost addresses chosen by the OS, so parallel
/// runs of this suite (other worktrees, leftover processes) never share ports.
fn free_addrs<const N: usize>() -> [String; N] {
    // Hold every listener until all are bound so the OS can't hand out a port twice.
    let listeners: [std::net::TcpListener; N] =
        std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    // shortcut: the port is free between this drop and StateStore binding it; pass a
    // bound listener into StateStore::open if another process ever wins that race.
    listeners.map(|l| l.local_addr().unwrap().to_string())
}

/// Polls `check` until it returns true, panicking with `what` after [`WAIT`].
async fn eventually<F, Fut>(what: &str, mut check: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + WAIT;
    while !check().await {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Waits until every store in `stores` names the same leader and returns it.
///
/// Every node bootstraps and campaigns at once, so right after start (or under
/// load) a deposed leader can still report itself leader until it hears the new
/// term. Agreement across all stores rules that out.
async fn leader<'a>(stores: &[&'a StateStore]) -> &'a StateStore {
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let mut named = Vec::with_capacity(stores.len());
        for store in stores {
            named.push(store.current_leader().await);
        }
        if let Some(Some(id)) = named.first().copied() {
            if named.iter().all(|n| *n == Some(id)) {
                if let Some(store) = stores.iter().find(|s| s.node_id() == id) {
                    return store;
                }
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for a leader"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn sample_node(id: u64, addr: &str) -> ClusterNode {
    ClusterNode {
        id,
        address: addr.to_string(),
        labels: HashMap::new(),
        status: NodeStatus::Active,
        capacity: ResourceSpec {
            cpus: 8.0,
            memory_bytes: 32 * 1024 * 1024 * 1024,
            gpus: 0,
        },
        wg_public_key: None,
        wg_endpoint: None,
        overlay_ip: None,
        tenant_id: minga_state::types::DEFAULT_TENANT_ID.to_owned(),
        last_seen_unix: None,
        role: Default::default(),
        reserved_ports: Vec::new(),
        nats_user_public_key: None,
    }
}

fn sample_service(id: &str) -> Service {
    Service {
        is_job: false,
        id: id.to_string(),
        tenant_id: "default".to_string(),
        name: id.to_string(),
        image: format!("registry.local/{id}:1.0"),
        replicas: 1,
        mode: ServiceMode::Replicated,
        constraints: Vec::new(),
        env: HashMap::new(),
        ports: Vec::new(),
        networks: vec!["default".to_string()],
        resources: ResourceSpec::default(),
        agent: None,
        egress: None,
        restart_policy: Default::default(),
        secrets: vec![],
        command: vec![],
        entrypoint: vec![],
        labels: HashMap::new(),
        healthcheck: None,
        mounts: vec![],
        user: None,
        update: Default::default(),
        rollback: None,
        previous: None,
        extra_hosts: vec![],
        stop_grace_period_secs: None,
        stop_signal: None,
        hardening: Default::default(),
    }
}

/// Opens a 3-node cluster. Returns the three stores and their addresses.
///
/// All three nodes are started concurrently. Node 1 initializes the cluster
/// with all three members.
async fn open_cluster() -> (StateStore, StateStore, StateStore, String, String, String) {
    let [addr1, addr2, addr3] = free_addrs();

    let mut peers: BTreeMap<u64, String> = BTreeMap::new();
    peers.insert(2, addr2.clone());
    peers.insert(3, addr3.clone());

    let mut peers2: BTreeMap<u64, String> = BTreeMap::new();
    peers2.insert(1, addr1.clone());
    peers2.insert(3, addr3.clone());

    let mut peers3: BTreeMap<u64, String> = BTreeMap::new();
    peers3.insert(1, addr1.clone());
    peers3.insert(2, addr2.clone());

    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let dir3 = tempfile::tempdir().unwrap();

    // Start all three nodes concurrently. `open` waits for a leader with no
    // deadline, so bound it here; try_join stops at the first failed node.
    let (store1, store2, store3) = tokio::time::timeout(WAIT, async {
        tokio::try_join!(
            StateStore::open(1, &addr1, dir1.path(), peers),
            StateStore::open(2, &addr2, dir2.path(), peers2),
            StateStore::open(3, &addr3, dir3.path(), peers3),
        )
    })
    .await
    .expect("3-node cluster did not start in time")
    .unwrap();

    // Leak the tempdirs — they'll be cleaned up on process exit.
    // (We can't return them because the stores borrow from them... actually
    // StateStore takes the path by reference and creates its own files, so
    // the tempdir must outlive the store. We use mem::forget to leak.)
    std::mem::forget(dir1);
    std::mem::forget(dir2);
    std::mem::forget(dir3);

    (store1, store2, store3, addr1, addr2, addr3)
}

#[tokio::test]
async fn follower_writes_forward_to_the_leader() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;

    let stores = [&store1, &store2, &store3];
    let mut follower: Option<&StateStore> = None;
    for store in stores {
        if !store.is_leader().await {
            follower = Some(store);
            break;
        }
    }
    let follower = follower.expect("a 3-node cluster has followers");

    // A write issued against a follower must commit via the leader —
    // node registration and the Docker API depend on this from any node.
    follower
        .upsert_service(sample_service("forwarded-svc"))
        .await
        .expect("follower write must forward to the leader");

    for store in [&store1, &store2, &store3] {
        eventually(
            "the forwarded write must replicate to every node",
            || async move { store.get_service("forwarded-svc").await.unwrap().is_some() },
        )
        .await;
    }
}

#[tokio::test]
async fn membership_changes_on_a_follower_name_the_leader() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;
    let stores = [&store1, &store2, &store3];
    let leader_id = leader(&stores).await.node_id();
    let mut follower = None;
    for store in stores {
        if !store.is_leader().await {
            follower = Some(store);
        }
    }
    let follower = follower.expect("a 3-node cluster has followers");

    // Any manager serves the API, so a follower must say who leads rather
    // than fail with an opaque Raft error (HTTP 500).
    for result in [
        follower.remove_manager(leader_id).await,
        follower.add_manager(9, "127.0.0.1:1".into()).await,
    ] {
        match result {
            Err(minga_state::StateError::NotLeader(Some(id))) => assert_eq!(id, leader_id),
            other => panic!("expected NotLeader(Some({leader_id})), got {other:?}"),
        }
    }
    assert_eq!(leader(&stores).await.manager_voters().await.len(), 3);
}

#[tokio::test]
async fn three_nodes_elect_leader() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;
    leader(&[&store1, &store2, &store3]).await;

    // Exactly one node should be the leader.
    let l1 = store1.is_leader().await;
    let l2 = store2.is_leader().await;
    let l3 = store3.is_leader().await;
    let leaders = [l1, l2, l3];
    assert_eq!(
        leaders.iter().filter(|&&l| l).count(),
        1,
        "exactly one leader expected, got {leaders:?}"
    );

    // All nodes should agree on who the leader is.
    let leader1 = store1.current_leader().await;
    let leader2 = store2.current_leader().await;
    let leader3 = store3.current_leader().await;
    assert_eq!(leader1, leader2, "nodes 1 and 2 disagree on leader");
    assert_eq!(leader2, leader3, "nodes 2 and 3 disagree on leader");
    assert!(leader1.is_some(), "a leader should be elected");

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
    store3.shutdown().await.unwrap();
}

#[tokio::test]
async fn write_replicates_to_all_nodes() {
    let (store1, store2, store3, addr1, _, _) = open_cluster().await;

    // Find the leader and write to it.
    let leader = leader(&[&store1, &store2, &store3]).await;

    leader.upsert_node(sample_node(1, &addr1)).await.unwrap();
    leader.upsert_service(sample_service("web")).await.unwrap();

    // All nodes should see the write (eventually — replication is async).
    for (i, store) in [&store1, &store2, &store3].iter().enumerate() {
        eventually("followers replicate the node and service", || async move {
            store.get_node(1).await.unwrap().is_some()
                && store.get_service("web").await.unwrap().is_some()
        })
        .await;
        let node = store.get_node(1).await.unwrap();
        assert!(node.is_some(), "node {i} should see the replicated node");
        assert_eq!(node.unwrap().id, 1);

        let svc = store.get_service("web").await.unwrap();
        assert!(svc.is_some(), "node {i} should see the replicated service");
        assert_eq!(svc.unwrap().replicas, 1);
    }

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
    store3.shutdown().await.unwrap();
}

#[tokio::test]
async fn replication_lag_is_non_zero_while_a_follower_is_behind() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;
    let stores = [&store1, &store2, &store3];
    let leader_id = leader(&stores).await.node_id();

    // A caught-up cluster reports zero lag.
    let leader_store = stores.iter().find(|s| s.node_id() == leader_id).unwrap();
    eventually("lag is zero while every follower is caught up", || async {
        leader_store.raft_metrics_snapshot().replication_lag == 0
    })
    .await;
    let snap = leader_store.raft_metrics_snapshot();
    assert!(snap.term >= 1, "term must be exported: {snap:?}");
    assert!(
        snap.commit_index >= snap.applied_index,
        "commit >= applied: {snap:?}"
    );

    // Stop one follower, then write through the leader: the stopped
    // follower's matched index stops advancing, so the leader's replication
    // lag must become non-zero.
    let mut owned = [Some(store1), Some(store2), Some(store3)];
    let follower_idx = (0..3)
        .find(|&i| owned[i].as_ref().unwrap().node_id() != leader_id)
        .expect("a 3-node cluster has followers");
    owned[follower_idx]
        .take()
        .unwrap()
        .shutdown()
        .await
        .unwrap();
    let leader_store = owned
        .iter()
        .flatten()
        .find(|s| s.node_id() == leader_id)
        .unwrap();
    for i in 0..5 {
        leader_store
            .upsert_service(sample_service(&format!("lag-svc-{i}")))
            .await
            .unwrap();
    }

    eventually("lag is non-zero while a follower is behind", || async {
        leader_store.raft_metrics_snapshot().replication_lag > 0
    })
    .await;

    // The gauge fed from the leader's replication state is non-zero and
    // exported by /metrics.
    let snap = leader_store.raft_metrics_snapshot();
    minga_telemetry::METRICS.record_raft_state(
        snap.term,
        snap.commit_index,
        snap.applied_index,
        snap.replication_lag,
    );
    let exposition = minga_telemetry::METRICS.gather().unwrap();
    assert!(
        exposition.contains(&format!(
            "minga_raft_replication_lag {}",
            snap.replication_lag
        )),
        "{exposition}"
    );
    assert!(snap.replication_lag > 0, "{snap:?}");
    assert!(exposition.contains("minga_raft_term"), "{exposition}");
    assert!(
        exposition.contains("minga_raft_commit_index"),
        "{exposition}"
    );
    assert!(
        exposition.contains("minga_raft_applied_index"),
        "{exposition}"
    );

    for store in owned.into_iter().flatten() {
        store.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn tenant_writes_replicate_to_all_nodes() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;
    let stores = [&store1, &store2, &store3];
    let leader = leader(&stores).await;

    leader
        .create_tenant(Tenant {
            nats_revoked_user_public_keys: Vec::new(),
            id: "tenant-a".into(),
            name: "Tenant A".into(),
            quotas: TenantQuotas::default(),
            created_at: 1_794_000_000,
            generation: 0,
        })
        .await
        .unwrap();

    for store in stores {
        eventually("tenant write replicates to every manager", || async move {
            store.get_tenant("tenant-a").await.unwrap().is_some()
        })
        .await;
        assert_eq!(
            store
                .get_tenant("tenant-a")
                .await
                .unwrap()
                .unwrap()
                .created_at,
            1_794_000_000
        );
    }

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
    store3.shutdown().await.unwrap();
}

#[tokio::test]
async fn multiple_writes_replicate() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;

    let leader = leader(&[&store1, &store2, &store3]).await;

    // Write 5 services.
    for i in 0..5 {
        leader
            .upsert_service(sample_service(&format!("svc-{i}")))
            .await
            .unwrap();
    }

    // All nodes should see all 5 services.
    for store in [&store1, &store2, &store3] {
        eventually("expected 5 services on all nodes", || async move {
            store.list_services().await.unwrap().len() == 5
        })
        .await;
    }

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
    store3.shutdown().await.unwrap();
}

#[tokio::test]
async fn leader_failover() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;

    // Wrap in Options so we can shut down the leader without borrow issues.
    let mut nodes: Vec<(u64, Option<StateStore>)> =
        vec![(1, Some(store1)), (2, Some(store2)), (3, Some(store3))];

    let stores: Vec<&StateStore> = nodes.iter().map(|(_, s)| s.as_ref().unwrap()).collect();
    let leader_id = leader(&stores).await.node_id();
    drop(stores);

    // Write some data before failover.
    for (id, store) in &nodes {
        if *id == leader_id {
            store
                .as_ref()
                .unwrap()
                .upsert_service(sample_service("before-failover"))
                .await
                .unwrap();
        }
    }

    // Shut down the leader.
    for (id, store) in &mut nodes {
        if *id == leader_id {
            store.take().unwrap().shutdown().await.unwrap();
        }
    }

    // Wait for the remaining nodes to elect a new leader.
    let survivors: Vec<&StateStore> = nodes.iter().filter_map(|(_, s)| s.as_ref()).collect();
    let new_leader_id = leader(&survivors).await.node_id();
    drop(survivors);
    assert_ne!(new_leader_id, leader_id, "new leader should be different");

    // Write after failover should work.
    for (id, store) in &nodes {
        if *id == new_leader_id {
            store
                .as_ref()
                .unwrap()
                .upsert_service(sample_service("after-failover"))
                .await
                .unwrap();
        }
    }

    // Both surviving nodes should see both writes.
    for (_, store) in &nodes {
        let Some(s) = store else { continue };
        eventually(
            "survivors see pre- and post-failover writes",
            || async move {
                s.get_service("before-failover").await.unwrap().is_some()
                    && s.get_service("after-failover").await.unwrap().is_some()
            },
        )
        .await;
    }

    // Shut down remaining nodes.
    for (_, store) in &mut nodes {
        if let Some(s) = store.take() {
            s.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn two_node_cluster() {
    // A 2-node cluster should also work (majority = 2).
    let [addr1, addr2] = free_addrs();

    let mut peers1: BTreeMap<u64, String> = BTreeMap::new();
    peers1.insert(2, addr2.clone());

    let mut peers2: BTreeMap<u64, String> = BTreeMap::new();
    peers2.insert(1, addr1.clone());

    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();

    let (store1, store2) = tokio::time::timeout(WAIT, async {
        tokio::try_join!(
            StateStore::open(1, &addr1, dir1.path(), peers1),
            StateStore::open(2, &addr2, dir2.path(), peers2),
        )
    })
    .await
    .expect("2-node cluster did not start in time")
    .unwrap();
    std::mem::forget(dir1);
    std::mem::forget(dir2);

    // One leader.
    let leader = leader(&[&store1, &store2]).await;
    let l1 = leader.node_id() == store1.node_id();
    assert_ne!(
        store1.is_leader().await,
        store2.is_leader().await,
        "exactly one of two nodes should be leader"
    );

    // Write and replicate.
    leader.upsert_service(sample_service("test")).await.unwrap();

    let follower = if l1 { &store2 } else { &store1 };
    eventually("follower should see replicated write", || async move {
        follower.get_service("test").await.unwrap().is_some()
    })
    .await;

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
}

#[tokio::test]
async fn cluster_grows_to_five_and_shrinks_without_restart() {
    let (store1, store2, store3, _, _, _) = open_cluster().await;
    let [addr4, addr5] = free_addrs();
    let dir4 = tempfile::tempdir().unwrap();
    let dir5 = tempfile::tempdir().unwrap();
    let store4 = tokio::time::timeout(WAIT, StateStore::open_join(4, &addr4, dir4.path()))
        .await
        .expect("fourth manager must open without waiting for a leader")
        .unwrap();
    let store5 = tokio::time::timeout(WAIT, StateStore::open_join(5, &addr5, dir5.path()))
        .await
        .expect("fifth manager must open without waiting for a leader")
        .unwrap();

    assert!(store4.current_leader().await.is_none());
    assert!(store4.manager_voters().await.is_empty());
    assert!(store5.current_leader().await.is_none());
    assert!(store5.manager_voters().await.is_empty());

    let cluster3 = [&store1, &store2, &store3];
    leader(&cluster3)
        .await
        .upsert_service(sample_service("before-join"))
        .await
        .unwrap();
    leader(&cluster3).await.add_manager(4, addr4).await.unwrap();

    eventually("the fourth manager catches up", || async {
        store4.get_service("before-join").await.unwrap().is_some()
    })
    .await;
    let cluster4 = [&store1, &store2, &store3, &store4];
    leader(&cluster4).await.add_manager(5, addr5).await.unwrap();
    eventually("the fifth manager catches up", || async {
        store5.get_service("before-join").await.unwrap().is_some()
    })
    .await;

    let cluster5 = [&store1, &store2, &store3, &store4, &store5];
    eventually(
        "all five voters observe the expanded configuration",
        || async {
            let (v1, v2, v3, v4, v5) = tokio::join!(
                store1.manager_voters(),
                store2.manager_voters(),
                store3.manager_voters(),
                store4.manager_voters(),
                store5.manager_voters(),
            );
            [v1.len(), v2.len(), v3.len(), v4.len(), v5.len()]
                .into_iter()
                .all(|count| count == 5)
        },
    )
    .await;

    leader(&cluster5).await.remove_manager(5).await.unwrap();
    eventually("four voters remain after removing manager five", || async {
        let (v1, v2, v3, v4) = tokio::join!(
            store1.manager_voters(),
            store2.manager_voters(),
            store3.manager_voters(),
            store4.manager_voters(),
        );
        [v1.len(), v2.len(), v3.len(), v4.len()]
            .into_iter()
            .all(|count| count == 4)
    })
    .await;

    leader(&cluster4).await.remove_manager(4).await.unwrap();
    eventually("the original three voters remain", || async {
        let (v1, v2, v3) = tokio::join!(
            store1.manager_voters(),
            store2.manager_voters(),
            store3.manager_voters(),
        );
        [v1.len(), v2.len(), v3.len()]
            .into_iter()
            .all(|count| count == 3)
    })
    .await;

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
    store3.shutdown().await.unwrap();
    store4.shutdown().await.unwrap();
    store5.shutdown().await.unwrap();
}

/// A manager that can be stopped and restarted on its address and data directory.
struct Manager {
    id: u64,
    addr: String,
    dir: tempfile::TempDir,
    store: Option<StateStore>,
    /// While stopped: owns the port and drops whatever dials it.
    port: Option<JoinHandle<()>>,
}

impl Manager {
    /// Starts manager 1 as a one-voter cluster, any other as a joiner. A port
    /// lost between `free_addrs` and the bind (#331) gets a new one.
    async fn start(id: u64) -> Self {
        for _ in 0..10 {
            let dir = tempfile::tempdir().unwrap();
            let [addr] = free_addrs();
            let open = async {
                if id == 1 {
                    StateStore::open(id, &addr, dir.path(), BTreeMap::new()).await
                } else {
                    StateStore::open_join(id, &addr, dir.path()).await
                }
            };
            match tokio::time::timeout(WAIT, open)
                .await
                .expect("manager did not open in time")
            {
                Ok(store) => {
                    return Self {
                        id,
                        addr,
                        dir,
                        store: Some(store),
                        port: None,
                    }
                }
                Err(StateError::Storage(error)) if error.contains("Address already in use") => {}
                Err(error) => panic!("manager {id}: {error}"),
            }
        }
        panic!("manager {id} found no free port");
    }

    fn store(&self) -> &StateStore {
        self.store.as_ref().expect("manager is stopped")
    }

    /// Shuts the manager down and waits until it has let go of its databases
    /// and its listener.
    async fn stop(&mut self) {
        let store = self.store.take().expect("manager is already stopped");
        store.shutdown().await.unwrap();
        for file in ["raft_log.redb", "state.redb"] {
            let path = self.dir.path().join(file);
            eventually("a stopped manager closes its databases", || async {
                redb::Database::open(&path).is_ok()
            })
            .await;
        }
        // Binding succeeds only once the manager no longer listens there.
        let addr = self.addr.as_str();
        eventually("a stopped manager closes its listener", || async move {
            TcpListener::bind(addr).await.is_ok()
        })
        .await;
        let held = TcpListener::bind(addr).await.unwrap();
        self.port = Some(tokio::spawn(
            async move { while held.accept().await.is_ok() {} },
        ));
    }

    /// Restarts a stopped manager from its own data directory.
    async fn restart(&mut self) {
        // shortcut: another process can take the port between this drop and the
        // bind; pass a bound listener into StateStore if that ever happens.
        let held = self.port.take().expect("manager is running");
        held.abort();
        let _ = held.await;
        let open = StateStore::open_join(self.id, &self.addr, self.dir.path());
        let store = tokio::time::timeout(WAIT, open)
            .await
            .unwrap_or_else(|_| panic!("manager {} did not restart in time", self.id))
            .unwrap_or_else(|error| panic!("restart of manager {}: {error}", self.id));
        self.store = Some(store);
    }
}

fn running(managers: &[Manager]) -> Vec<&StateStore> {
    managers.iter().filter_map(|m| m.store.as_ref()).collect()
}

/// Index into `managers` of the leader every running manager agrees on.
async fn leader_index(managers: &[Manager]) -> usize {
    leader(&running(managers)).await.node_id() as usize - 1
}

/// Waits until each running manager's own applied state holds exactly `ids`.
async fn all_apply(managers: &[Manager], ids: &[&str]) {
    let mut expected = ids.to_vec();
    expected.sort_unstable();
    for store in running(managers) {
        let what = format!("manager {} applies {expected:?}", store.node_id());
        eventually(&what, || async {
            let services = store.list_services().await.unwrap();
            let mut held: Vec<&str> = services.iter().map(|s| s.id.as_str()).collect();
            held.sort_unstable();
            held == expected
        })
        .await;
    }
}

async fn write(store: &StateStore, id: &str) -> Result<(), StateError> {
    // `propose` does not bound a forwarded write (#302).
    tokio::time::timeout(WAIT, store.upsert_service(sample_service(id)))
        .await
        .unwrap_or_else(|_| panic!("write {id} did not return"))
}

/// Index of the last entry in a stopped manager's Raft log.
fn disk_log_end(dir: &Path) -> u64 {
    let db = redb::Database::open(dir.join("raft_log.redb")).unwrap();
    let tx = db.begin_read().unwrap();
    let logs = tx.open_table(RAFT_LOGS).unwrap();
    let (index, _) = logs.last().unwrap().expect("the log has entries");
    index.value()
}

/// #287: five managers keep working without two of them, the leader included,
/// and commit nothing without three.
#[tokio::test(flavor = "multi_thread")]
async fn five_managers_survive_losing_two_and_commit_nothing_without_three() {
    let mut managers = vec![Manager::start(1).await];
    for id in 2..=5 {
        let joiner = Manager::start(id).await;
        let leading = leader(&running(&managers)).await;
        leading.add_manager(id, joiner.addr.clone()).await.unwrap();
        managers.push(joiner);
    }
    eventually("all five managers see five voters", || async {
        for store in running(&managers) {
            if store.manager_voters().await.len() != 5 {
                return false;
            }
        }
        true
    })
    .await;
    let first = leader_index(&managers).await;
    write(managers[first].store(), "before-loss").await.unwrap();
    all_apply(&managers, &["before-loss"]).await;

    // Two down, the leader included: the other three elect and commit.
    let follower = (first + 1) % 5;
    managers[first].stop().await;
    managers[follower].stop().await;
    let second = leader_index(&managers).await;
    assert!(second != first && second != follower);
    write(managers[second].store(), "two-down").await.unwrap();
    all_apply(&managers, &["before-loss", "two-down"]).await;
    let committed = managers[second].store().last_log_index().unwrap();

    // Third down, the new leader: two of five elect nobody, so a write is
    // refused outright and enters no log.
    managers[second].stop().await;
    eventually("the last two managers lose the leader", || async {
        for store in running(&managers) {
            if store.current_leader().await.is_some() {
                return false;
            }
        }
        true
    })
    .await;
    for store in running(&managers) {
        assert!(!store.raft_ready());
        let log_end = store.last_log_index();
        match write(store, "refused").await {
            Err(StateError::Raft(error)) => {
                assert!(error.contains("forward request to: None"), "{error}")
            }
            other => panic!("expected a refusal for want of a leader, got {other:?}"),
        }
        assert_eq!(store.last_log_index(), log_end);
    }

    // All three come back from their own disks. The first two missed a write.
    for i in [first, follower] {
        assert!(disk_log_end(managers[i].dir.path()) < committed);
    }
    for i in [first, follower, second] {
        managers[i].restart().await;
    }
    all_apply(&managers, &["before-loss", "two-down"]).await;
    let third = leader_index(&managers).await;
    write(managers[third].store(), "recovered").await.unwrap();
    let mut expected = vec!["before-loss", "two-down", "recovered"];
    // Exact sets: the refused write did not apply later on any manager.
    all_apply(&managers, &expected).await;

    // Three down, the leader not among them: it still believes it leads, but
    // cannot commit.
    let leading = leader_index(&managers).await;
    let down = [1, 2, 3].map(|step| (leading + step) % 5);
    let other = (leading + 4) % 5;
    for i in down {
        managers[i].stop().await;
    }
    let stale = managers[leading].store();
    eventually("the leader sees its quorum is gone", || async {
        !stale.raft_ready()
    })
    .await;
    assert!(stale.is_leader().await);
    let log_end = stale.last_log_index();
    match write(stale, "pending").await {
        Err(StateError::Storage(error)) => assert_eq!(error, "write timed out"),
        other => panic!("expected the write to time out, got {other:?}"),
    }
    assert!(stale.last_log_index() > log_end);
    eventually("the other survivor logs the uncommitted entry", || async {
        managers[other].store().last_log_index() == stale.last_log_index()
    })
    .await;
    all_apply(&managers, &expected).await;

    // The caller saw an error, yet the entry stays in the log and commits as
    // soon as a third manager is back.
    managers[down[0]].restart().await;
    expected.push("pending");
    all_apply(&managers, &expected).await;
    for i in [down[1], down[2]] {
        managers[i].restart().await;
    }
    all_apply(&managers, &expected).await;

    for manager in managers {
        manager.store.unwrap().shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn removing_the_last_manager_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let store = StateStore::open(1, "127.0.0.1:0", dir.path(), BTreeMap::new())
        .await
        .unwrap();
    let error = store.remove_manager(1).await.unwrap_err().to_string();
    assert!(error.contains("last manager"));
    store.shutdown().await.unwrap();
}

#[tokio::test]
async fn v1_migration_removes_workers_in_one_membership_change() {
    let (store1, store2, store3, addr1, addr2, addr3) = open_cluster().await;
    let cluster = [&store1, &store2, &store3];
    let initial_leader = leader(&cluster).await;
    for (id, addr, role) in [
        (1, addr1.as_str(), minga_state::types::NodeRole::Manager),
        (2, addr2.as_str(), minga_state::types::NodeRole::Manager),
        (3, addr3.as_str(), minga_state::types::NodeRole::Worker),
    ] {
        let mut node = sample_node(id, addr);
        node.role = role;
        initial_leader.upsert_node(node).await.unwrap();
    }

    let leader = leader(&cluster).await;
    let removed = leader.migrate_manager_voters(vec![1, 2]).await.unwrap();
    assert_eq!(removed, vec![3]);
    eventually("workers leave the voter configuration", || async {
        let (v1, v2, v3) = tokio::join!(
            store1.manager_voters(),
            store2.manager_voters(),
            store3.manager_voters(),
        );
        [v1, v2, v3]
            .iter()
            .all(|voters| voters.len() == 2 && !voters.contains(&3))
    })
    .await;

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
    store3.shutdown().await.unwrap();
}

/// ADR 0009 / #188: two managers on builds that implement different levels.
/// The raise to the higher level is refused, and the level stays where it was.
#[tokio::test]
async fn raising_apply_rules_is_refused_while_a_manager_implements_a_lower_level() {
    let [addr1, addr2] = free_addrs();
    let peers1 = BTreeMap::from([(2, addr2.clone())]);
    let peers2 = BTreeMap::from([(1, addr1.clone())]);
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let (store1, store2) = tokio::time::timeout(WAIT, async {
        tokio::try_join!(
            StateStore::open(1, &addr1, dir1.path(), peers1),
            StateStore::open(2, &addr2, dir2.path(), peers2),
        )
    })
    .await
    .expect("2-node cluster did not start in time")
    .unwrap();
    std::mem::forget(dir1);
    std::mem::forget(dir2);
    let stores = [&store1, &store2];
    let _ = leader(&stores).await;

    // Manager 1 runs a build that implements level 2; manager 2 an older one.
    store2.pretend_implemented_apply_rules(1);
    let status = store1.apply_rules_status().await.unwrap();
    assert_eq!(status.level, 1);
    assert_eq!(status.implemented, 2);
    assert_eq!(
        status
            .managers
            .iter()
            .map(|m| (m.id, m.implemented))
            .collect::<Vec<_>>(),
        vec![(1, Some(2)), (2, Some(1))]
    );

    let error = store1.set_apply_rules(2).await.unwrap_err().to_string();
    assert!(error.contains("manager 2 (level 1)"), "{error}");
    // The lagging manager cannot raise the level either: its own build stops at 1.
    let error = store2.set_apply_rules(2).await.unwrap_err().to_string();
    assert!(error.contains("up to level 1"), "{error}");
    for store in stores {
        assert_eq!(store.apply_rules().await.unwrap(), 1);
    }

    // The same cluster with nothing to wait for raises as before.
    store1.pretend_implemented_apply_rules(1);
    store1.set_apply_rules(1).await.unwrap();

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
}

/// Commits enough writes on `store` for openraft's default policy (snapshot
/// every 5,000 entries, keep 1,000) to purge past `after`, ending with `marker`.
async fn write_past_purge(store: &StateStore, after: Option<u64>, marker: &str) -> u64 {
    for i in 0..6_100 {
        store
            .upsert_service(sample_service(&format!("busy-{}", i % 20)))
            .await
            .unwrap();
    }
    store.upsert_service(sample_service(marker)).await.unwrap();
    eventually("the leader purges its log after a snapshot", || async {
        store.last_purged_index() > after
    })
    .await;
    store.last_purged_index().unwrap()
}

#[tokio::test]
async fn managers_behind_the_purged_log_catch_up_by_snapshot() {
    let [addr1, addr2, addr3] = free_addrs();
    let dir1 = tempfile::tempdir().unwrap();
    let dir2 = tempfile::tempdir().unwrap();
    let dir3 = tempfile::tempdir().unwrap();
    let store1 = StateStore::open(1, &addr1, dir1.path(), BTreeMap::new())
        .await
        .unwrap();
    let purged = write_past_purge(&store1, None, "before-join").await;

    // New managers start after the entries they need were purged.
    let store2 = StateStore::open_join(2, &addr2, dir2.path()).await.unwrap();
    let store3 = StateStore::open_join(3, &addr3, dir3.path()).await.unwrap();
    store1.add_manager(2, addr2.clone()).await.unwrap();
    store1.add_manager(3, addr3.clone()).await.unwrap();
    for store in [&store2, &store3] {
        eventually("a new manager installs the snapshot", || async {
            store.get_service("before-join").await.unwrap().is_some()
                && store.last_log_index() == store1.last_log_index()
        })
        .await;
    }

    // A manager stopped until the leader purged past it rejoins the same way;
    // managers 1 and 2 keep quorum meanwhile.
    store3.shutdown().await.unwrap();
    write_past_purge(&store1, Some(purged), "while-down").await;
    let store3 = StateStore::open_join(3, &addr3, dir3.path()).await.unwrap();
    eventually("the stopped manager catches up", || async {
        store3.get_service("while-down").await.unwrap().is_some()
            && store3.last_log_index() == store1.last_log_index()
    })
    .await;
    // The leader still takes writes.
    store1
        .upsert_service(sample_service("after-rejoin"))
        .await
        .unwrap();

    store1.shutdown().await.unwrap();
    store2.shutdown().await.unwrap();
    store3.shutdown().await.unwrap();
}

const RAFT_META: TableDefinition<&str, &[u8]> = TableDefinition::new("raft_meta");
const RAFT_LOGS: TableDefinition<u64, &[u8]> = TableDefinition::new("raft_logs");

/// A stopped manager's Raft log file. Its tasks drop the file a moment after
/// `shutdown` returns.
fn raft_log(dir: &Path) -> redb::Database {
    let deadline = std::time::Instant::now() + WAIT;
    loop {
        match redb::Database::create(dir.join("raft_log.redb")) {
            Ok(db) => return db,
            Err(redb::DatabaseError::DatabaseAlreadyOpen)
                if std::time::Instant::now() < deadline =>
            {
                std::thread::sleep(Duration::from_millis(20));
            }
            Err(error) => panic!("{error}"),
        }
    }
}

/// Makes a stopped manager's log one an older build wrote: no replay floor.
fn forget_replay_floor(dir: &Path) {
    let db = raft_log(dir);
    let tx = db.begin_write().unwrap();
    tx.open_table(RAFT_META)
        .unwrap()
        .remove("replay_floor")
        .unwrap()
        .expect("every log records a replay floor");
    tx.commit().unwrap();
}

/// The purge `open` starts (#242) must finish on the leader and on a
/// follower, and must not wait for a manager that stays down.
#[tokio::test]
async fn upgraded_managers_purge_their_old_log_while_one_stays_down() {
    let addrs = free_addrs::<3>();
    let dirs: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let open = |i: usize| {
        let peers = (0..3)
            .filter(|peer| *peer != i)
            .map(|peer| (peer as u64 + 1, addrs[peer].clone()))
            .collect();
        StateStore::open(i as u64 + 1, &addrs[i], dirs[i].path(), peers)
    };

    let (store1, store2, store3) =
        tokio::time::timeout(WAIT, async { tokio::try_join!(open(0), open(1), open(2)) })
            .await
            .expect("3-node cluster did not start in time")
            .unwrap();
    let mut stores = vec![store1, store2, store3];
    let leading = leader(&[&stores[0], &stores[1], &stores[2]]).await;
    leading.upsert_service(sample_service("old")).await.unwrap();
    let old = leading.last_log_index();
    let leading = leading.node_id();
    for store in &stores {
        eventually("every manager holds the write", || async {
            store.get_service("old").await.unwrap().is_some()
        })
        .await;
    }
    // The leader stops last, so no election moves it. The follower that stops
    // first is the one that stays down.
    stores.sort_by_key(|store| store.node_id() == leading);
    let order: Vec<usize> = stores.iter().map(|s| s.node_id() as usize - 1).collect();
    for store in stores {
        store.shutdown().await.unwrap();
    }
    for dir in &dirs {
        forget_replay_floor(dir.path());
    }

    let (down, follower, lead) = (order[0], order[1], order[2]);
    let (follower, lead) =
        tokio::time::timeout(WAIT, async { tokio::try_join!(open(follower), open(lead)) })
            .await
            .expect("a manager waited for the one that is down")
            .unwrap();
    for store in [&follower, &lead] {
        eventually("a manager purges while another is down", || async {
            store.last_purged_index() >= old
        })
        .await;
    }

    // The last one starts later and still purges past its own old log.
    let down = tokio::time::timeout(WAIT, open(down))
        .await
        .expect("the last manager did not start in time")
        .unwrap();
    eventually("the last manager purges", || async {
        down.last_purged_index() >= old
    })
    .await;
    assert!(down.get_service("old").await.unwrap().is_some());

    for store in [follower, lead, down] {
        store.shutdown().await.unwrap();
    }
}

/// Three managers where one, a follower, holds a last entry it never learned
/// was committed. All are stopped, and the follower's log is an older build's.
struct UnlearnedEntry {
    addrs: [String; 3],
    dirs: [tempfile::TempDir; 3],
    leader: usize,
    follower: usize,
    index: u64,
}

impl UnlearnedEntry {
    async fn new() -> Self {
        let addrs = free_addrs::<3>();
        let dirs: [_; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
        let open = |i: usize| {
            let peers = (0..3)
                .filter(|peer| *peer != i)
                .map(|peer| (peer as u64 + 1, addrs[peer].clone()))
                .collect();
            StateStore::open(i as u64 + 1, &addrs[i], dirs[i].path(), peers)
        };
        let (store1, store2, store3) =
            tokio::time::timeout(WAIT, async { tokio::try_join!(open(0), open(1), open(2)) })
                .await
                .expect("3-node cluster did not start in time")
                .unwrap();
        let mut stores = vec![store1, store2, store3];
        let leading = leader(&[&stores[0], &stores[1], &stores[2]]).await;
        leading.upsert_service(sample_service("old")).await.unwrap();
        let leading = leading.node_id();
        for store in &stores {
            eventually("every manager holds the write", || async {
                store.get_service("old").await.unwrap().is_some()
            })
            .await;
        }
        // Let the commit index reach the followers.
        tokio::time::sleep(Duration::from_millis(700)).await;
        stores.sort_by_key(|store| store.node_id() == leading);
        let (follower, other, lead) = (stores.remove(0), stores.remove(0), stores.remove(0));
        let (follower_i, lead_i) = (follower.node_id() as usize - 1, lead.node_id() as usize - 1);
        let index = follower.last_log_index().unwrap() + 1;
        follower.shutdown().await.unwrap();
        lead.upsert_service(sample_service("later")).await.unwrap();
        other.shutdown().await.unwrap();
        lead.shutdown().await.unwrap();

        // Hand the follower the leader's next entry, as an append it received.
        let entry = {
            let db = raft_log(dirs[lead_i].path());
            let tx = db.begin_read().unwrap();
            let logs = tx.open_table(RAFT_LOGS).unwrap();
            let entry = logs.get(index).unwrap().unwrap().value().to_vec();
            entry
        };
        {
            let db = raft_log(dirs[follower_i].path());
            let tx = db.begin_write().unwrap();
            tx.open_table(RAFT_LOGS)
                .unwrap()
                .insert(index, entry.as_slice())
                .unwrap();
            tx.commit().unwrap();
        }
        forget_replay_floor(dirs[follower_i].path());
        Self {
            addrs,
            dirs,
            leader: lead_i,
            follower: follower_i,
            index,
        }
    }

    /// Opens manager `i` on `addr`, failing instead of hanging.
    async fn open(&self, i: usize, addr: &str) -> StateStore {
        tokio::time::timeout(
            WAIT,
            StateStore::open_join(i as u64 + 1, addr, self.dirs[i].path()),
        )
        .await
        .unwrap_or_else(|_| panic!("open of manager {} did not return", i + 1))
        .unwrap()
    }

    /// The two managers that hold the cluster's quorum, back up.
    async fn open_others(&self) -> (StateStore, StateStore) {
        let other = 3 - self.leader - self.follower;
        tokio::join!(
            self.open(self.leader, &self.addrs[self.leader]),
            self.open(other, &self.addrs[other]),
        )
    }
}

/// The follower comes back on another address: it can dial the leader, and the
/// leader cannot reach it (#242).
#[tokio::test]
async fn a_cut_off_manager_with_an_unlearned_entry_starts_and_purges_once_reached() {
    let c = UnlearnedEntry::new().await;
    let (lead, other) = c.open_others().await;
    let [elsewhere] = free_addrs();

    let cut = c.open(c.follower, &elsewhere).await;
    assert!(cut.last_purged_index() < Some(c.index), "not pending");
    tokio::time::timeout(WAIT, cut.shutdown())
        .await
        .expect("shutdown with a pending purge did not return")
        .unwrap();

    let reached = c.open(c.follower, &c.addrs[c.follower]).await;
    eventually("the reached manager purges", || async {
        reached.last_purged_index() >= Some(c.index)
    })
    .await;
    assert!(reached.get_service("later").await.unwrap().is_some());

    for store in [lead, other, reached] {
        store.shutdown().await.unwrap();
    }
}

/// No leader will ever replicate to a removed manager, so its purge cannot
/// finish; it starts anyway (#242).
#[tokio::test]
async fn a_removed_manager_with_an_unlearned_entry_starts() {
    let c = UnlearnedEntry::new().await;
    let (lead, other) = c.open_others().await;
    let removed_id = c.follower as u64 + 1;
    leader(&[&lead, &other])
        .await
        .remove_manager(removed_id)
        .await
        .unwrap();

    let removed = c.open(c.follower, &c.addrs[c.follower]).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert!(removed.last_purged_index() < Some(c.index));
    tokio::time::timeout(WAIT, removed.shutdown())
        .await
        .expect("shutdown with a pending purge did not return")
        .unwrap();

    for store in [lead, other] {
        store.shutdown().await.unwrap();
    }
}

/// Leadership moves to a manager whose purge is still pending: it refuses too.
#[tokio::test]
async fn a_new_leader_with_a_pending_purge_refuses_to_add_a_manager() {
    let c = UnlearnedEntry::new().await;
    let others: Vec<usize> = (0..3).filter(|i| *i != c.leader).collect();
    for i in &others {
        hold_purge_pending(c.dirs[*i].path());
    }
    let (old, first, second) = tokio::join!(
        c.open(c.leader, &c.addrs[c.leader]),
        c.open(others[0], &c.addrs[others[0]]),
        c.open(others[1], &c.addrs[others[1]]),
    );

    old.shutdown().await.unwrap();
    eventually("a new leader is elected", || async {
        let (a, b) = (first.current_leader().await, second.current_leader().await);
        a == b && a.is_some_and(|id| id == first.node_id() || id == second.node_id())
    })
    .await;
    let new = leader(&[&first, &second]).await;
    let [addr4] = free_addrs();
    let error = new.add_manager(4, addr4).await.unwrap_err().to_string();
    assert!(error.contains("cannot add a manager yet"), "{error}");
    assert_eq!(new.raft_diagnostics().await.members.len(), 3);

    for store in [first, second] {
        store.shutdown().await.unwrap();
    }
}

/// Records a replay floor from a term the cluster never reaches in a test, so
/// the purge stays pending whoever leads.
fn hold_purge_pending(dir: &Path) {
    let db = raft_log(dir);
    let tx = db.begin_write().unwrap();
    {
        let logs = tx.open_table(RAFT_LOGS).unwrap();
        let (_, last) = logs.last().unwrap().unwrap();
        let last: serde_json::Value = serde_json::from_slice(last.value()).unwrap();
        let mut floor = last["log_id"].clone();
        floor["leader_id"]["term"] = 1_000_000.into();
        tx.open_table(RAFT_META)
            .unwrap()
            .insert(
                "replay_floor",
                serde_json::to_vec(&floor).unwrap().as_slice(),
            )
            .unwrap();
    }
    tx.commit().unwrap();
}

/// Stops a manager and waits until it has let go of its files and its address.
async fn stop(store: StateStore, dir: &Path, addr: &str) {
    store.shutdown().await.unwrap();
    for file in ["raft_log.redb", "state.redb"] {
        let path = dir.join(file);
        eventually("a stopped manager closes its databases", || async {
            redb::Database::open(&path).is_ok()
        })
        .await;
    }
    eventually("a stopped manager closes its listener", || async {
        std::net::TcpListener::bind(addr).is_ok()
    })
    .await;
}

/// `N` voting managers, where manager `i + 1` uses `addrs[i]` and `dirs[i]`.
struct Grown<const N: usize> {
    addrs: [String; N],
    dirs: [tempfile::TempDir; N],
    stores: Vec<Option<StateStore>>,
}

async fn grown_cluster<const N: usize>() -> Grown<N> {
    let addrs = free_addrs::<N>();
    let dirs: [_; N] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
    let mut stores: Vec<Option<StateStore>> = Vec::with_capacity(N);
    stores.push(Some(
        StateStore::open(1, &addrs[0], dirs[0].path(), BTreeMap::new())
            .await
            .unwrap(),
    ));
    for i in 1..N {
        let id = i as u64 + 1;
        let joiner = StateStore::open_join(id, &addrs[i], dirs[i].path())
            .await
            .unwrap();
        let running: Vec<&StateStore> = stores.iter().flatten().collect();
        let leading = leader(&running).await;
        leading.add_manager(id, addrs[i].clone()).await.unwrap();
        stores.push(Some(joiner));
    }
    for store in stores.iter().flatten() {
        eventually("every manager knows all voters", || async {
            store.manager_voters().await.len() == N
                && store.get_tenant("default").await.unwrap().is_some()
        })
        .await;
    }
    Grown {
        addrs,
        dirs,
        stores,
    }
}

/// Stops a follower out of `N` managers, then leaders until quorum is gone, and
/// restarts the follower. The leader saved on its disk is still down, yet it
/// must start and give the cluster its quorum back (#341).
async fn restart_while_the_saved_leader_is_down<const N: usize>() {
    let Grown {
        addrs,
        dirs,
        mut stores,
    } = grown_cluster::<N>().await;
    let running: Vec<&StateStore> = stores.iter().flatten().collect();
    let follower = leader(&running).await.node_id() as usize % N;
    let store = stores[follower].take().unwrap();
    stop(store, dirs[follower].path(), &addrs[follower]).await;
    while stores.iter().flatten().count() > N / 2 {
        let running: Vec<&StateStore> = stores.iter().flatten().collect();
        let leading = leader(&running).await.node_id() as usize - 1;
        let store = stores[leading].take().unwrap();
        stop(store, dirs[leading].path(), &addrs[leading]).await;
    }

    let id = follower as u64 + 1;
    let open = StateStore::open_join(id, &addrs[follower], dirs[follower].path());
    let restarted = tokio::time::timeout(WAIT, open)
        .await
        .expect("the restarted manager did not start in time")
        .expect("the restarted manager failed to start");
    stores[follower] = Some(restarted);

    let running: Vec<&StateStore> = stores.iter().flatten().collect();
    leader(&running)
        .await
        .upsert_service(sample_service("recovered"))
        .await
        .unwrap();
    for store in running {
        eventually("every running manager applies the write", || async {
            store.get_service("recovered").await.unwrap().is_some()
        })
        .await;
    }
    for store in stores.into_iter().flatten() {
        store.shutdown().await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_among_three_managers_restores_quorum_without_the_old_leader() {
    restart_while_the_saved_leader_is_down::<3>().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_restart_among_five_managers_restores_quorum_without_the_old_leaders() {
    restart_while_the_saved_leader_is_down::<5>().await;
}

/// The old leader's own disk names it leader. Without quorum its open neither
/// fails nor returns, so nothing on it acts as leader, until a second manager
/// is back (#341).
#[tokio::test(flavor = "multi_thread")]
async fn a_restarted_leader_without_quorum_waits_for_it() {
    let Grown {
        addrs,
        dirs,
        mut stores,
    } = grown_cluster::<3>().await;
    let running: Vec<&StateStore> = stores.iter().flatten().collect();
    let old = leader(&running).await.node_id() as usize - 1;
    let other = (old + 1) % 3;
    // The leader stops last, so no election moves it.
    for i in [other, (old + 2) % 3, old] {
        let store = stores[i].take().unwrap();
        stop(store, dirs[i].path(), &addrs[i]).await;
    }
    let open = |i: usize| StateStore::open_join(i as u64 + 1, &addrs[i], dirs[i].path());

    let alone = open(old);
    tokio::pin!(alone);
    // Longer than one write's deadline, so a timed-out write is retried.
    let early = tokio::time::timeout(Duration::from_secs(12), &mut alone).await;
    assert!(early.is_err(), "open returned without quorum");
    let (alone, second) = tokio::time::timeout(WAIT, async { tokio::join!(alone, open(other)) })
        .await
        .expect("two of three managers did not start");
    let (alone, second) = (alone.unwrap(), second.unwrap());

    leader(&[&alone, &second])
        .await
        .upsert_service(sample_service("recovered"))
        .await
        .unwrap();
    alone.shutdown().await.unwrap();
    second.shutdown().await.unwrap();
}

#[tokio::test]
async fn open_fails_when_its_address_is_taken() {
    let held = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = held.local_addr().unwrap().to_string();
    let dir = tempfile::tempdir().unwrap();

    let opened = StateStore::open(1, &addr, dir.path(), BTreeMap::new()).await;

    assert!(opened.is_err());
}
