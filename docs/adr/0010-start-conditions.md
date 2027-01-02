# ADR 0010: Start conditions for `depends_on`

**Status:** Accepted, not implemented yet  
**Date:** 2027-01-01  
**Deciders:** Ferru  
**Issue:** [#401](https://github.com/lithqube/minga/issues/401)

## Context

Compose lets a service wait for another one: until it has started, until it is healthy, or until it has finished with exit code 0. Minga reads these conditions, checks the names, refuses cycles, and then starts everything at once. `restart: true` is also read and ignored.

An application that starts before its database usually recovers by restarting. An application that starts before its one-time migration may run against the wrong schema. A common Compose file has that shape: the migration waits for a healthy database, and the application waits for the migration.

Four facts in the code shape the design:

1. Only the leader's planner creates tasks (`reconcile.rs`, `plan`). A node starts what it is assigned.
2. A task with a healthcheck reports `Starting` until it is healthy and `Running` afterwards. A task that exited with code 0 and is not restarted reports `Stopped` with that exit code. The leader already reads both on every pass.
3. A task ID contains a hash of its spec, so a changed migration image is a new task.
4. A node remembers finished tasks only in memory, so a finished job runs again when Minga restarts ([#413](https://github.com/lithqube/minga/issues/413)).

## Decision

### 1. The leader holds back task creation

The planner creates a task of a service only when every condition of that service is met. The gate applies to new tasks only. It never stops, restarts or removes a running one.

While the gate is shut, the planner leaves the service's rollout untouched. With `stop-first`, the old task therefore keeps running until its replacement is allowed to start.

### 2. What meets a condition

All replicas the dependency should have now must meet it. They are compared by task ID, so a task of an older revision does not count.

| Condition | Met when |
|---|---|
| `service_started` | each task has reported a container |
| `service_healthy` | each task reports `Running` |
| `service_completed_successfully` | each task reports `Stopped` with exit code 0 |

A missing report never meets a condition.

Reports outlive their task today, and an unchanged service that is deployed again gets the same task ID. The old "finished" report of a migration would then open the gate before the new run has started. The leader therefore deletes a task's old report before it creates the task, and does not create the task while that delete fails.

### 3. What is refused, by name

| In the file | Why |
|---|---|
| `service_healthy` on a service without an enabled `healthcheck` | it would mean "started"; Minga does not read a healthcheck from the image |
| `service_completed_successfully` on a service with `restart: always` or `unless-stopped` | it never finishes |
| `restart: true` | not implemented; today it is ignored without a word |

`required: false` keeps today's meaning for a missing service. For a service that exists, the condition still applies until the dependency has failed for good; then the gate opens.

### 4. What happens when things change

| Event | Result |
|---|---|
| Update of the dependency and the dependent in one deploy | `minga deploy` sends services in dependency order, and the gate waits for the new revision of the dependency |
| The job fails | dependents wait, and their old tasks keep running; `minga deploy` and `service inspect` name the job and its exit code. A new revision of the job runs again |
| The dependency becomes unhealthy later | nothing; running tasks stay |
| A container crashes, or its node restarts | it starts again without the gate, because the task exists already |
| A task moves to another node | it is a new placement, so the gate applies |
| A finished job's node is lost | the job runs again on another node, so a job must be safe to repeat |
| The leader changes | the new leader decides from Raft state and task reports; the gate keeps nothing in memory |
| The bus is unavailable | the pass is skipped, as today |
| A stack is removed and deployed again unchanged | its jobs run again, and the gate waits for the new run |
| The dependency is removed | new tasks wait and say so; removal is not blocked |
| A rollback | the gate applies; the old tasks stay until it opens |

### 5. Where it is stored

`Service` gets `depends_on`, a list of service ID, condition and `required`. It is not part of `TaskSpec`, so adding or changing a condition does not replace running tasks.

This raises the state format, with a migration that gives existing services an empty list and a test that opens an older snapshot. Apply rules do not change, because the gate runs in the planner and not in apply.

`minga deploy` carries the list in a service label, as it does for the stop signal. It refuses to deploy a file with conditions to a manager that does not report support for them, as it does for host addresses.

`docker stack deploy` drops `depends_on` in the Docker client, so Minga cannot see or refuse it there. The Compose documentation will say so.

### 6. Finished jobs stay finished

[#413](https://github.com/lithqube/minga/issues/413) is fixed first, in its own pull request. Without it the gate would hold for the first deploy, and a reboot would still repeat the migration beside the running application.

## Tenancy checklist

1. **Owner.** The list belongs to a service, which has a tenant.
2. **API.** A dependency is looked up in the caller's tenant. A service of another tenant answers 404, the same as one that does not exist. A cycle is refused.
3. **Bus.** No new subject or key. The planner reads the task reports of the same tenant.
4. **Node.** No change; a node sees a held-back task only once it is created.
5. **Shared plane.** The list is limited to 64 entries per service. A shut gate costs one lookup per entry and pass, and delays only its own service.
6. **Audit.** Covered by the audit entry of the service create or update.
7. **Test.** Two tenants with the same service name: one tenant's healthy service does not open the other's gate, and naming it returns 404.

## Alternatives considered

| Alternative | Verdict |
|---|---|
| Refuse every condition except `service_started` | Rejected. It is honest and small, but a file with a one-time migration could not deploy. |
| `minga deploy` waits between services | Rejected. The order would be lost when the client stops, and for every later placement. |
| The node waits before it starts a container | Rejected. The dependency may run on another node, and nodes do not read each other's reports. |
| A gate on every restart | Rejected. A short database outage would keep a crashed application down, and Compose does not do it either. |

## Consequences

- **Positive:** stacks with migrations start in the right order, and the order survives a leader change.
- **Negative:** a dependency that never becomes healthy keeps its dependents from starting. Today they would start and fail on their own.
- **Negative:** a file with a plain `depends_on` list starts more slowly than today, because that list means `service_started`.

## Delivery

1. Keep finished jobs finished (#413).
2. Refuse what section 3 lists, and send services in dependency order.
3. Add the field, the migration, the planner gate and the messages.
4. Check with a real application of that shape once `file:` secrets work (#402).
