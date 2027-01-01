//! Reconciliation: diffs desired state against actual tasks and emits
//! the actions needed to converge.
//!
//! This is a pure function — no I/O. The [`crate::Scheduler`] calls it
//! with the current cluster state and applies the returned actions to
//! the state store via Raft.
//!
//! The diff is ID-based: [`crate::placement`] produces deterministic task
//! IDs, so a task that already exists with the right ID is left alone,
//! a missing one is created, and a stale one (for a service that was
//! scaled down or removed) is removed.

use std::collections::{HashMap, HashSet};

use minga_state::types::{
    ClusterNode, FailureAction, Network, NodeId, Service, ServiceId, Task, TaskId, TaskState,
    UpdateOrder,
};

use crate::placement::{place_around, slot_of, Claimed};

/// An action the reconcile loop should take to converge the cluster.
#[derive(Debug, Clone, PartialEq)]
pub enum ReconcileAction {
    /// Create (or overwrite) a task in the state store.
    CreateTask(Box<Task>),
    /// Remove a task from the state store. Carries the node_id so the
    /// scheduler can publish a stop command to the right node via the bus.
    RemoveTask { task_id: TaskId, node_id: NodeId },
    /// A rollout failed: put the service's previous spec back.
    RollbackService(ServiceId),
    /// A rollout finished its monitor window: forget the previous spec.
    SettleService(ServiceId),
}

fn is_live(task: &Task) -> bool {
    !matches!(task.state, TaskState::Stopped | TaskState::Failed)
}

fn has_failed(task: &Task) -> bool {
    task.state == TaskState::Failed || task.restarts > 0
}

/// Whether a task has been up for at least `secs`.
fn has_run_for(task: &Task, secs: u64, now_unix: u64) -> bool {
    task.running_since_unix
        .is_none_or(|since| since + secs <= now_unix)
}

fn remove_action(task: &Task) -> ReconcileAction {
    ReconcileAction::RemoveTask {
        task_id: task.id.clone(),
        node_id: task.node_id,
    }
}

/// Computes the actions needed to make the cluster's tasks match the
/// desired services.
///
/// - `services`: the desired services (from Raft state).
/// - `tasks`: the current tasks (from Raft state).
/// - `nodes`: nodes already filtered to those with current bus leases.
/// - `networks`: the cluster networks (from Raft), for task IPs.
/// - `now_unix`: current unix time, for rollout monitor windows.
pub fn plan(
    services: &[Service],
    tasks: &[Task],
    nodes: &[ClusterNode],
    networks: &[Network],
    now_unix: u64,
) -> Vec<ReconcileAction> {
    let mut actions = Vec::new();

    // Index existing tasks by service ID.
    let mut existing_by_service: HashMap<&str, Vec<&Task>> = HashMap::new();
    for task in tasks {
        existing_by_service
            .entry(task.service_id.as_str())
            .or_default()
            .push(task);
    }

    let service_ids: HashSet<&str> = services.iter().map(|s| s.id.as_str()).collect();

    // Every service is placed against the same stored tasks, so the addresses
    // this pass hands out are carried from one service to the next.
    let mut claimed = Claimed::new();

    // --- per-service: create missing, remove stale ----------------------------
    for service in services {
        // Placement keeps a slot on its stored node while that node has room.
        let desired = place_around(service, nodes, tasks, networks, &claimed);
        let existing = existing_by_service
            .get(service.id.as_str())
            .map(|v| v.as_slice())
            .unwrap_or(&[]);
        let existing_by_id: HashMap<&str, &Task> =
            existing.iter().map(|t| (t.id.as_str(), *t)).collect();
        let desired_ids: HashSet<&str> = desired.iter().map(|t| t.id.as_str()).collect();
        let desired_slots: HashSet<&str> = desired.iter().map(|t| slot_of(&t.id)).collect();

        // Stale tasks either hand their slot to a newer revision, or have
        // no successor (a scale-down, or a node became ineligible).
        let mut outgoing: HashMap<&str, Vec<&Task>> = HashMap::new();
        for task in existing {
            if desired_ids.contains(task.id.as_str()) {
                continue;
            }
            if desired_slots.contains(slot_of(&task.id)) {
                outgoing.entry(slot_of(&task.id)).or_default().push(task);
            } else {
                actions.push(remove_action(task));
            }
        }

        let update = service.update;
        let current = |t: &Task| existing_by_id.get(t.id.as_str()).copied();

        // A rollout keeps the previous spec until it settles; a failure of
        // the new revision before then follows `failure_action`.
        let in_rollout = service.previous.is_some();
        if in_rollout
            && update.failure_action == FailureAction::Rollback
            && desired.iter().any(|t| current(t).is_some_and(has_failed))
        {
            actions.push(ReconcileAction::RollbackService(service.id.clone()));
            continue;
        }

        // A host-mode port can't be held by two tasks on one node at once.
        // Ingress ports are shared backends, so start-first keeps one serving.
        let order = if service
            .ports
            .iter()
            .any(|p| p.published.is_some() && p.mode == minga_state::types::PortMode::Host)
        {
            UpdateOrder::StopFirst
        } else {
            service.update.order
        };

        // Tasks starting now, or still starting, use up the update budget.
        let busy = desired
            .iter()
            .filter(|t| match current(t) {
                Some(task) if task.node_id != t.node_id => false,
                Some(task) if has_failed(task) => update.failure_action != FailureAction::Continue,
                Some(task) => {
                    task.state != TaskState::Running
                        || !has_run_for(task, update.delay_secs, now_unix)
                }
                None => !outgoing
                    .get(slot_of(&t.id))
                    .is_some_and(|old| old.iter().any(|o| is_live(o))),
            })
            .count();
        let mut budget = match service.update.parallelism {
            0 => usize::MAX,
            n => (n as usize).saturating_sub(busy),
        };

        let first_new = actions.len();
        for task in &desired {
            let old = outgoing
                .get(slot_of(&task.id))
                .map_or(&[][..], Vec::as_slice);

            if let Some(new) = current(task) {
                if new.node_id != task.node_id {
                    // Placement changed. Reassign the stable task ID; projection
                    // cleanup removes its old bus key.
                    actions.push(ReconcileAction::CreateTask(Box::new(task.clone())));
                    continue;
                }
                // With a healthcheck, Running means the first probe passed.
                // A new task that fails leaves the old one up.
                if new.state == TaskState::Running && !has_failed(new) {
                    actions.extend(old.iter().map(|o| remove_action(o)));
                }
                continue;
            }

            let (live, dead): (Vec<&Task>, Vec<&Task>) = old.iter().partition(|o| is_live(o));
            actions.extend(dead.iter().map(|o| remove_action(o)));
            if live.is_empty() {
                actions.push(ReconcileAction::CreateTask(Box::new(task.clone())));
            } else if budget > 0 {
                budget -= 1;
                match order {
                    UpdateOrder::StartFirst => {
                        actions.push(ReconcileAction::CreateTask(Box::new(task.clone())));
                    }
                    // The replacement is created on a later pass, once the
                    // old task is gone.
                    UpdateOrder::StopFirst => {
                        actions.extend(live.iter().map(|o| remove_action(o)));
                    }
                }
            }
        }

        // Only tasks written in this pass claim an address: a replacement held
        // back by the update budget takes none from a later service.
        for action in &actions[first_new..] {
            let ReconcileAction::CreateTask(task) = action else {
                continue;
            };
            for (network, ip) in &task.spec.ips {
                if let Ok(ip) = ip.parse() {
                    claimed
                        .entry(network.clone())
                        .or_default()
                        .push((task.id.clone(), ip));
                }
            }
        }

        let settled = desired.iter().all(|t| {
            current(t).is_some_and(|task| {
                task.state == TaskState::Running
                    && !has_failed(task)
                    && has_run_for(task, update.monitor_secs, now_unix)
            })
        });
        if in_rollout && outgoing.is_empty() && settled {
            actions.push(ReconcileAction::SettleService(service.id.clone()));
        }
    }

    // --- orphaned tasks: service was deleted ----------------------------------
    for task in tasks {
        if !service_ids.contains(task.service_id.as_str()) {
            actions.push(ReconcileAction::RemoveTask {
                task_id: task.id.clone(),
                node_id: task.node_id,
            });
        }
    }

    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::placement::place_service;
    use minga_state::types::{
        NodeStatus, PortMapping, ResourceSpec, ServiceMode, TaskSpec, UpdatePolicy,
    };
    use std::collections::HashMap;

    fn node(id: u64) -> ClusterNode {
        ClusterNode {
            id,
            address: format!("10.0.0.{id}:50051"),
            labels: HashMap::new(),
            status: NodeStatus::Active,
            capacity: ResourceSpec {
                cpus: 8.0,
                memory_bytes: 1 << 34,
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

    fn svc(id: &str, replicas: u32) -> Service {
        Service {
            is_job: false,
            id: id.to_string(),
            tenant_id: "default".to_string(),
            name: id.to_string(),
            image: "nginx:latest".to_string(),
            replicas,
            mode: ServiceMode::Replicated,
            constraints: Vec::new(),
            env: HashMap::new(),
            ports: vec![PortMapping {
                host_ip: None,
                target: 80,
                published: None,
                protocol: "tcp".to_string(),
                mode: minga_state::types::PortMode::Ingress,
            }],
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

    /// The revision placement gives every `svc()` task.
    fn rev() -> String {
        let placed = place_service(&svc("web", 1), &[node(1)], &[], &[], 0);
        placed[0].id.rsplit_once('.').unwrap().1.to_string()
    }

    fn task(id: &str, service_id: &str, node_id: u64) -> Task {
        Task {
            id: format!("{id}.{}", rev()),
            tenant_id: "default".to_string(),
            service_id: service_id.to_string(),
            node_id,
            state: TaskState::Running,
            spec: TaskSpec {
                image: "nginx:latest".to_string(),
                env: HashMap::new(),
                ports: vec![],
                resources: ResourceSpec::default(),
                ..Default::default()
            },
            restarts: 0,
            running_since_unix: None,
            last_error: None,
            last_exit_code: None,
        }
    }

    fn task_ids(actions: &[ReconcileAction]) -> Vec<String> {
        actions
            .iter()
            .map(|a| match a {
                ReconcileAction::CreateTask(t) => format!("+{}", slot_of(&t.id)),
                ReconcileAction::RemoveTask { task_id, .. } => {
                    format!("-{}", slot_of(task_id))
                }
                ReconcileAction::RollbackService(id) => format!("rollback {id}"),
                ReconcileAction::SettleService(id) => format!("settle {id}"),
            })
            .collect()
    }

    fn updated(order: UpdateOrder, parallelism: u32, replicas: u32) -> Service {
        Service {
            is_job: false,
            image: "nginx:2".to_string(),
            update: UpdatePolicy {
                parallelism,
                order,
                ..Default::default()
            },
            ..svc("web", replicas)
        }
    }

    fn running(service: &Service, nodes: &[ClusterNode]) -> Vec<Task> {
        let mut tasks = place_service(service, nodes, &[], &[], 0);
        tasks.iter_mut().for_each(|t| t.state = TaskState::Running);
        tasks
    }

    /// Applies actions the way the scheduler does.
    fn apply(tasks: &mut Vec<Task>, actions: Vec<ReconcileAction>) {
        for action in actions {
            match action {
                ReconcileAction::CreateTask(t) => tasks.push(*t),
                ReconcileAction::RemoveTask { task_id, .. } => tasks.retain(|t| t.id != task_id),
                _ => {}
            }
        }
    }

    fn mark_new_running(tasks: &mut [Task]) {
        for t in tasks.iter_mut().filter(|t| t.spec.image == "nginx:2") {
            t.state = TaskState::Running;
        }
    }

    #[test]
    fn stop_first_update_removes_then_creates() {
        let nodes = vec![node(1)];
        let mut tasks = running(&svc("web", 1), &nodes);
        let services = vec![updated(UpdateOrder::StopFirst, 1, 1)];

        let actions = plan(&services, &tasks, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["-web.1"]);
        apply(&mut tasks, actions);

        let actions = plan(&services, &tasks, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["+web.1"]);
        apply(&mut tasks, actions);
        assert!(plan(&services, &tasks, &nodes, &[], 0).is_empty());
    }

    #[test]
    fn start_first_update_keeps_old_until_new_runs() {
        let nodes = vec![node(1)];
        let mut tasks = running(&svc("web", 1), &nodes);
        let services = vec![updated(UpdateOrder::StartFirst, 1, 1)];

        let actions = plan(&services, &tasks, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["+web.1"]);
        apply(&mut tasks, actions);
        assert_eq!(tasks.len(), 2);

        // Still starting: nothing moves.
        assert!(plan(&services, &tasks, &nodes, &[], 0).is_empty());

        mark_new_running(&mut tasks);
        let actions = plan(&services, &tasks, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["-web.1"]);
        apply(&mut tasks, actions);
        assert_eq!(tasks.len(), 1);
        assert_eq!(tasks[0].spec.image, "nginx:2");
    }

    #[test]
    fn start_first_leaves_old_running_when_new_fails() {
        let nodes = vec![node(1)];
        let mut tasks = running(&svc("web", 1), &nodes);
        let services = vec![updated(UpdateOrder::StartFirst, 1, 1)];

        let actions = plan(&services, &tasks, &nodes, &[], 0);
        apply(&mut tasks, actions);
        for t in tasks.iter_mut().filter(|t| t.spec.image == "nginx:2") {
            t.state = TaskState::Failed;
        }
        assert!(plan(&services, &tasks, &nodes, &[], 0).is_empty());
    }

    /// A service mid-rollout from `svc("web", 1)` to `nginx:2`.
    fn rolling(failure_action: FailureAction, monitor_secs: u64) -> Service {
        let mut service = updated(UpdateOrder::StartFirst, 1, 1);
        service.update.failure_action = failure_action;
        service.update.monitor_secs = monitor_secs;
        service.previous = Some(Box::new(svc("web", 1)));
        service
    }

    #[test]
    fn a_restart_during_the_rollout_triggers_rollback() {
        let nodes = vec![node(1)];
        let service = rolling(FailureAction::Rollback, 30);
        let mut tasks = running(&svc("web", 1), &nodes);
        let services = vec![service];
        let actions = plan(&services, &tasks, &nodes, &[], 0);
        apply(&mut tasks, actions);
        for t in tasks.iter_mut().filter(|t| t.spec.image == "nginx:2") {
            t.restarts = 1;
        }
        let actions = plan(&services, &tasks, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["rollback web"]);
    }

    #[test]
    fn pause_holds_the_rollout_and_keeps_the_old_task() {
        let nodes = vec![node(1)];
        let services = vec![rolling(FailureAction::Pause, 30)];
        let mut tasks = running(&svc("web", 1), &nodes);
        let actions = plan(&services, &tasks, &nodes, &[], 0);
        apply(&mut tasks, actions);
        for t in tasks.iter_mut().filter(|t| t.spec.image == "nginx:2") {
            t.state = TaskState::Running;
            t.restarts = 1;
        }
        assert!(plan(&services, &tasks, &nodes, &[], 0).is_empty());
    }

    #[test]
    fn rollout_settles_only_after_the_monitor_window() {
        let nodes = vec![node(1)];
        let services = vec![rolling(FailureAction::Rollback, 30)];
        let mut tasks = running(&services[0], &nodes);
        tasks[0].running_since_unix = Some(1000);
        assert!(plan(&services, &tasks, &nodes, &[], 1029).is_empty());
        let actions = plan(&services, &tasks, &nodes, &[], 1030);
        assert_eq!(task_ids(&actions), vec!["settle web"]);
    }

    #[test]
    fn delay_spaces_out_batches() {
        let nodes = vec![node(1)];
        let mut service = updated(UpdateOrder::StartFirst, 1, 2);
        service.update.delay_secs = 10;
        let services = vec![service];
        let mut tasks = running(&svc("web", 2), &nodes);
        let actions = plan(&services, &tasks, &nodes, &[], 1000);
        apply(&mut tasks, actions);
        for t in tasks.iter_mut().filter(|t| t.spec.image == "nginx:2") {
            t.state = TaskState::Running;
            t.running_since_unix = Some(1000);
        }
        let held = plan(&services, &tasks, &nodes, &[], 1009);
        assert_eq!(task_ids(&held), vec!["-web.1"]);
        let next = plan(&services, &tasks, &nodes, &[], 1010);
        assert_eq!(task_ids(&next), vec!["-web.1", "+web.2"]);
    }

    #[test]
    fn parallelism_limits_tasks_replaced_at_once() {
        let nodes = vec![node(1)];
        let mut tasks = running(&svc("web", 2), &nodes);
        let services = vec![updated(UpdateOrder::StartFirst, 1, 2)];

        let actions = plan(&services, &tasks, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["+web.1"]);
        apply(&mut tasks, actions);

        mark_new_running(&mut tasks);
        let actions = plan(&services, &tasks, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["-web.1", "+web.2"]);
    }

    #[test]
    fn host_port_forces_stop_first_but_ingress_keeps_start_first() {
        let nodes = vec![node(1)];
        let actions_for = |mode| {
            let published = vec![PortMapping {
                host_ip: None,
                target: 80,
                published: Some(80),
                protocol: "tcp".to_string(),
                mode,
            }];
            let old = Service {
                is_job: false,
                ports: published.clone(),
                ..svc("web", 1)
            };
            let tasks = running(&old, &nodes);
            let services = vec![Service {
                ports: published,
                ..updated(UpdateOrder::StartFirst, 1, 1)
            }];
            task_ids(&plan(&services, &tasks, &nodes, &[], 0))
        };

        assert_eq!(
            actions_for(minga_state::types::PortMode::Host),
            vec!["-web.1"]
        );
        let ingress = actions_for(minga_state::types::PortMode::Ingress);
        assert!(
            ingress.iter().all(|id| !id.starts_with('-')),
            "ingress update must start the replacement first: {ingress:?}"
        );
        assert!(!ingress.is_empty());
    }

    fn network(subnet: &str) -> Network {
        Network {
            id: "default".to_string(),
            tenant_id: "default".to_string(),
            name: "default".to_string(),
            driver: "overlay".to_string(),
            attachable: false,
            subnet: Some(subnet.to_string()),
            wg_port: None,
            labels: Default::default(),
        }
    }

    #[test]
    fn a_stored_gateway_address_stays_until_the_task_is_replaced() {
        let networks = [network("10.100.1.0/24")];
        let services = [svc("web", 1)];
        let mut tasks = place_service(&services[0], &[node(1)], &[], &networks, 0);
        tasks[0]
            .spec
            .ips
            .insert("default".into(), "10.100.1.1".into());

        // Same node: the stored task is left as it is.
        assert!(plan(&services, &tasks, &[node(1)], &networks, 0).is_empty());

        // Its node is gone: the task written for the new one has a task address.
        let actions = plan(&services, &tasks, &[node(2)], &networks, 0);
        let [ReconcileAction::CreateTask(moved)] = actions.as_slice() else {
            panic!("expected one CreateTask, got {actions:?}");
        };
        assert_eq!(moved.node_id, 2);
        assert_ne!(moved.spec.ips["default"], "10.100.1.1");
    }

    fn on_address(mut task: Task, host: u8) -> Task {
        let ip = format!("10.100.1.{host}");
        task.spec.ips.insert("default".into(), ip);
        task
    }

    /// The slot and `default` address of every task the actions write.
    fn created(actions: &[ReconcileAction]) -> Vec<(&str, Option<&str>)> {
        actions
            .iter()
            .filter_map(|action| match action {
                ReconcileAction::CreateTask(t) => Some((
                    slot_of(&t.id),
                    t.spec.ips.get("default").map(String::as_str),
                )),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_retained_gateway_task_leaves_the_last_address_to_a_new_replica() {
        // A /29 has five task addresses: other tasks hold four of them.
        let networks = [network("10.100.1.0/29")];
        let mut tasks: Vec<Task> = (2..=5)
            .map(|host| on_address(task(&format!("other.{host}"), "other", 1), host))
            .collect();
        tasks.push(on_address(task("web.1", "web", 1), 1));

        let actions = plan(&[svc("web", 2)], &tasks, &[node(1)], &networks, 0);
        assert_eq!(created(&actions), [("web.2", Some("10.100.1.6"))]);
    }

    #[test]
    fn services_gaining_tasks_in_one_pass_get_distinct_addresses() {
        // Five tasks on the five task addresses of a /29.
        let networks = [network("10.100.1.0/29")];
        let nodes = [node(1), node(2), node(3)];
        let mut agent = svc("agent", 0);
        agent.mode = ServiceMode::Global;

        let actions = plan(&[agent, svc("web", 2)], &[], &nodes, &networks, 0);
        let addresses: Vec<_> = created(&actions).iter().map(|(_, ip)| *ip).collect();
        let distinct: std::collections::HashSet<_> = addresses.iter().flatten().collect();
        assert_eq!((addresses.len(), distinct.len()), (5, 5), "{addresses:?}");
    }

    #[test]
    fn a_later_service_gets_no_address_once_the_pass_used_the_last_one() {
        let networks = [network("10.100.1.0/29")];
        let tasks: Vec<Task> = (2..=5)
            .map(|host| on_address(task(&format!("other.{host}"), "other", 1), host))
            .collect();
        let services = [svc("api", 1), svc("web", 1)];

        let actions = plan(&services, &tasks, &[node(1)], &networks, 0);
        assert_eq!(
            created(&actions),
            [("api.1", Some("10.100.1.6")), ("web.1", None)]
        );
    }

    #[test]
    fn a_task_that_keeps_its_node_or_moves_keeps_its_address() {
        // Two free addresses: `api` is planned first and must take neither
        // of the stored ones.
        let networks = [network("10.100.1.0/29")];
        let kept = on_address(task("web.1", "web", 1), 2);
        let moved = on_address(task("web.2", "web", 9), 3);
        let tasks = [kept, moved];
        let services = [svc("api", 3), svc("web", 2)];

        let actions = plan(&services, &tasks, &[node(1)], &networks, 0);
        let written = created(&actions);
        // `web.1` is not written, so its record stays as stored.
        assert_eq!(written.last(), Some(&("web.2", Some("10.100.1.3"))));
        let mut new: Vec<_> = written[..written.len() - 1]
            .iter()
            .map(|(_, ip)| *ip)
            .collect();
        new.sort();
        assert_eq!(
            new,
            [Some("10.100.1.4"), Some("10.100.1.5"), Some("10.100.1.6")]
        );
    }

    #[test]
    fn a_replacement_not_created_yet_reserves_no_address() {
        // `web` replaces one task per pass: two old and one held address
        // leave two, one for the replacement and one for `zed`.
        let networks = [network("10.100.1.0/29")];
        let old = svc("web", 2);
        let mut tasks = place_service(&old, &[node(1)], &[], &networks, 0);
        tasks.iter_mut().for_each(|t| t.state = TaskState::Running);
        let taken: Vec<&String> = tasks.iter().map(|t| &t.spec.ips["default"]).collect();
        let free: Vec<u8> = (2..=6)
            .filter(|host| !taken.contains(&&format!("10.100.1.{host}")))
            .collect();
        tasks.push(on_address(task("other.1", "other", 1), free[0]));
        let services = [updated(UpdateOrder::StartFirst, 1, 2), svc("zed", 1)];

        let actions = plan(&services, &tasks, &[node(1)], &networks, 0);
        let written = created(&actions);
        assert_eq!(
            written.iter().map(|(slot, _)| *slot).collect::<Vec<_>>(),
            ["web.1", "zed.1"]
        );
        assert!(written.iter().all(|(_, ip)| ip.is_some()), "{written:?}");
        assert_ne!(written[0].1, written[1].1);
    }

    #[test]
    fn new_service_creates_tasks() {
        let nodes = vec![node(1), node(2)];
        let services = vec![svc("web", 2)];
        let actions = plan(&services, &[], &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["+web.1", "+web.2"]);
    }

    #[test]
    fn no_changes_no_actions() {
        let nodes = vec![node(1), node(2)];
        let services = vec![svc("web", 2)];
        // Place first to get the exact task IDs placement would produce.
        let desired = place_service(&services[0], &nodes, &[], &[], 0);
        let actions = plan(&services, &desired, &nodes, &[], 0);
        assert!(actions.is_empty());
    }

    #[test]
    fn scale_up_creates_only_missing() {
        let nodes = vec![node(1), node(2)];
        // Service scaled from 1 to 2 replicas.
        let services = vec![svc("web", 2)];
        let existing = vec![task("web.1", "web", 1)];
        let actions = plan(&services, &existing, &nodes, &[], 0);
        // web.1 already exists, web.2 is new.
        assert_eq!(task_ids(&actions), vec!["+web.2"]);
    }

    #[test]
    fn scale_down_removes_excess() {
        let nodes = vec![node(1), node(2)];
        // Service scaled from 3 to 1 replica.
        let services = vec![svc("web", 1)];
        let existing = vec![
            task("web.1", "web", 1),
            task("web.2", "web", 2),
            task("web.3", "web", 1),
        ];
        let actions = plan(&services, &existing, &nodes, &[], 0);
        let mut ids = task_ids(&actions);
        ids.sort();
        assert_eq!(ids, vec!["-web.2", "-web.3"]);
    }

    #[test]
    fn deleted_service_removes_all_tasks() {
        let nodes = vec![node(1)];
        let services: Vec<Service> = vec![];
        let existing = vec![task("web.1", "web", 1), task("web.2", "web", 1)];
        let actions = plan(&services, &existing, &nodes, &[], 0);
        let mut ids = task_ids(&actions);
        ids.sort();
        assert_eq!(ids, vec!["-web.1", "-web.2"]);
    }

    #[test]
    fn task_on_missing_node_is_reassigned_to_live_node() {
        let service = svc("web", 1);
        let existing = vec![task("web.1", "web", 1)];

        let actions = plan(&[service], &existing, &[node(2)], &[], 0);

        assert_eq!(actions.len(), 1);
        let ReconcileAction::CreateTask(reassigned) = &actions[0] else {
            panic!("missing-node task should be reassigned");
        };
        assert_eq!(reassigned.id, existing[0].id);
        assert_eq!(reassigned.node_id, 2);
    }

    #[test]
    fn reassigned_task_stays_on_replacement_when_old_node_returns() {
        let service = svc("web", 1);
        let existing = vec![task("web.1", "web", 2)];

        let actions = plan(&[service], &existing, &[node(1), node(2)], &[], 0);

        assert!(actions.is_empty());
    }

    /// Runs a pass and applies it, a create replacing the stored task.
    fn pass(service: &Service, tasks: &mut Vec<Task>, nodes: &[ClusterNode]) -> usize {
        let actions = plan(std::slice::from_ref(service), tasks, nodes, &[], 0);
        let count = actions.len();
        for action in actions {
            match action {
                ReconcileAction::CreateTask(t) => {
                    tasks.retain(|old| old.id != t.id);
                    tasks.push(*t);
                }
                ReconcileAction::RemoveTask { task_id, .. } => tasks.retain(|t| t.id != task_id),
                _ => {}
            }
        }
        count
    }

    fn slot_nodes(tasks: &[Task]) -> Vec<u64> {
        let mut nodes: Vec<u64> = tasks.iter().map(|t| t.node_id).collect();
        nodes.sort();
        nodes
    }

    #[test]
    fn a_kept_replica_leaves_its_host_port_node_to_no_second_replica() {
        let mut service = svc("web", 2);
        service.ports[0].published = Some(8080);
        service.ports[0].mode = minga_state::types::PortMode::Host;
        let nodes = [node(1), node(2)];
        // Slot 1 moved to node 2 while node 1 was down; slot 2 never placed.
        let mut tasks = running(&service, &[node(2)]);
        tasks.retain(|t| slot_of(&t.id) == "web.1");

        pass(&service, &mut tasks, &nodes);

        assert_eq!(slot_nodes(&tasks), [1, 2]);
        assert_eq!(
            pass(&service, &mut tasks, &nodes),
            0,
            "second pass moves nothing"
        );
    }

    #[test]
    fn two_replicas_already_stacked_on_one_host_port_node_spread_in_one_pass() {
        let mut service = svc("web", 2);
        service.ports[0].published = Some(8080);
        service.ports[0].mode = minga_state::types::PortMode::Host;
        let nodes = [node(1), node(2)];
        // The state the old rewrite left behind: both slots stored on node 2.
        let mut tasks = running(&service, &nodes);
        tasks.iter_mut().for_each(|t| t.node_id = 2);

        pass(&service, &mut tasks, &nodes);

        assert_eq!(slot_nodes(&tasks), [1, 2]);
        assert_eq!(
            pass(&service, &mut tasks, &nodes),
            0,
            "second pass moves nothing"
        );
    }

    #[test]
    fn a_kept_replica_leaves_no_room_for_a_second_on_a_full_node() {
        let mut service = svc("web", 2);
        service.resources.cpus = 3.0;
        let small = |id| ClusterNode {
            capacity: ResourceSpec {
                cpus: 4.0,
                ..node(id).capacity
            },
            ..node(id)
        };
        let nodes = [small(1), small(2)];
        let mut tasks = running(&service, &[small(2)]);
        tasks.retain(|t| slot_of(&t.id) == "web.1");

        pass(&service, &mut tasks, &nodes);

        assert_eq!(slot_nodes(&tasks), [1, 2]);
        assert_eq!(
            pass(&service, &mut tasks, &nodes),
            0,
            "second pass moves nothing"
        );
    }

    #[test]
    fn node_becomes_ineligible_removes_task() {
        let nodes = vec![node(1)];
        let mut service = svc("web", 1);
        service.constraints = vec!["node.labels.gpu == true".to_string()];
        // Node 1 has no gpu label → no eligible nodes → task should be removed.
        let existing = vec![task("web.1", "web", 1)];
        let actions = plan(&[service], &existing, &nodes, &[], 0);
        assert_eq!(task_ids(&actions), vec!["-web.1"]);
    }

    #[test]
    fn multiple_services_independent() {
        let nodes = vec![node(1), node(2)];
        let services = vec![svc("web", 1), svc("api", 2)];
        let existing = vec![task("web.1", "web", 1)];
        let actions = plan(&services, &existing, &nodes, &[], 0);
        let mut ids = task_ids(&actions);
        ids.sort();
        assert_eq!(ids, vec!["+api.1", "+api.2"]);
    }

    #[test]
    fn global_service_reconcile() {
        let nodes = vec![node(1), node(2), node(3)];
        let mut service = svc("agent", 0);
        service.mode = ServiceMode::Global;
        let actions = plan(&[service], &[], &nodes, &[], 0);
        let mut ids = task_ids(&actions);
        ids.sort();
        assert_eq!(ids, vec!["+agent.1", "+agent.2", "+agent.3"]);
    }
}
