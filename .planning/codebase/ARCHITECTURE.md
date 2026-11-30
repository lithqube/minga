<!-- refreshed: 2026-11-29 -->
# Architecture

**Analysis Date:** 2026-11-29

## System Overview

```text
┌──────────────────────────────────────────────────────────────────────┐
│ Clients: `minga deploy` (Compose), docker CLI, `minga-ctl`, MCP        │
│ `crates/minga-cli/src/deploy.rs` · `crates/minga-ctl/` · `.../mcp.rs`  │
└───────────────┬──────────────────────────────────────────────────────┘
                │ Docker Engine API over mTLS (cert: CN=caller OU=role O=tenant)
                ▼
┌──────────────────────────────────────────────────────────────────────┐
│ MANAGER (`minga manager`, Raft voter)                                  │
│  API `crates/minga-api` ──► Raft state `crates/minga-state` (openraft, │
│                             redb)  ◄── Scheduler `crates/minga-scheduler`│
│  Telemetry `crates/minga-telemetry` (/readyz, metrics)                 │
│  Embedded NATS sidecar (separate Go process) `crates/minga-cli/src/sidecar.rs`│
└───────────────┬──────────────────────────────────────────────────────┘
                │ JetStream: MINGA_ASSIGN_<tenant>, MINGA_STATUS, MINGA_LEASES,
                │ MINGA_LOGS_<tenant>, events, usage  (`crates/minga-bus`)
                ▼
┌──────────────────────────────────────────────────────────────────────┐
│ WORKER (`minga worker`, NOT in Raft, one tenant per node)              │
│  Supervisor `crates/minga-node/src/supervisor.rs`                      │
│  ├─ containerd runtime `crates/minga-node/src/containerd/`             │
│  ├─ sandbox (wasmtime / firecracker) `crates/minga-sandbox`            │
│  ├─ netns + WireGuard mesh `crates/minga-node/src/netns.rs`, `wireguard.rs`, `crates/minga-net`│
│  └─ egress proxy (opt-in) `crates/minga-egress`                        │
└──────────────────────────────────────────────────────────────────────┘
```

## Component Responsibilities

| Component | Responsibility | File |
|-----------|----------------|------|
| CLI binary | Single `minga` binary; subcommands manager, worker, deploy, validate, state, net, wg, tls, secret, sandbox, egress, agent, mcp, logs, image | `crates/minga-cli/src/main.rs` |
| API | Docker Engine API + Minga endpoints, auth (mTLS/token, roles, tenant), translation to state types, NATS credential minting | `crates/minga-api/src/server.rs`, `handlers.rs`, `auth.rs`, `translate.rs`, `nats_credentials.rs` |
| State | Raft log store, state machine, `StateCommand` apply, persisted JSON codec + format version, join tokens | `crates/minga-state/src/state_machine.rs`, `command.rs`, `codec.rs`, `log_store.rs`, `store.rs`, `types.rs`, `apply_rules.rs` |
| Scheduler | Reconcile desired vs actual, placement with hard tenant filter, constraints, isolation, network assignment, projection to assignment KV | `crates/minga-scheduler/src/reconcile.rs`, `placement.rs`, `constraints.rs`, `isolation.rs`, `netassign.rs` |
| Bus | `EventBus` trait with NATS and in-memory impls; tenant-first subject helpers; TLS | `crates/minga-bus/src/lib.rs`, `nats.rs`, `memory.rs`, `subjects.rs`, `tls.rs` |
| Compose | Strict Compose parser (unknown keys fail), interpolation, agent extension | `crates/minga-compose/src/model.rs`, `keys.rs`, `interpolate.rs`, `agent.rs`, `project.rs` |
| Node | Worker supervisor, registration/lease, health, failures, secrets, containerd client, netns rules | `crates/minga-node/src/*.rs` |
| Sandbox | `SandboxRuntime` trait; wasmtime and firecracker backends; warm pool | `crates/minga-sandbox/src/runtime.rs`, `wasmtime_rt.rs`, `firecracker.rs`, `pool.rs` |
| Net | CIDR/IPAM, overlay, embedded DNS server, WireGuard config | `crates/minga-net/src/*.rs` |
| Egress | Per-worker HTTP proxy: routes, workload identity, budgets, cache, redaction, usage events | `crates/minga-egress/src/proxy.rs` et al. |
| Telemetry | Logging, Prometheus metrics, health/readiness serving | `crates/minga-telemetry/src/*.rs` |
| minga-ctl | Operator CLI (library + binary) talking to the API over HTTP/SSH transport | `crates/minga-ctl/src/cmd/*.rs`, `transport.rs`, `api.rs` |

## Pattern Overview

**Overall:** Control-plane / data-plane split. Raft-replicated desired state on managers, event-bus (JetStream) actual state, reconciling supervisors on workers. Layered crates with trait seams for backends.

**Key Characteristics:**
- Only desired state and placement go through Raft (`StateCommand` in `crates/minga-state/src/command.rs`). Heartbeats/leases, task status, logs, events, usage and agent run steps go through JetStream (`docs/adr/0002-event-bus-nats.md`, `docs/adr/0006-workers-leave-raft.md`).
- Workers are not Raft members; they read only their own keys in `MINGA_ASSIGN_<tenant>` and write `MINGA_STATUS` / `MINGA_LEASES`.
- Hot path stays in Rust; NATS (Go) runs as a separate process, never via FFI (`docs/adr/0001-language-split.md`).
- Compose files deploy unchanged; unknown keys are errors (`crates/minga-compose/src/keys.rs`).
- Backends behind traits with mock impls for tests: `EventBus` (`crates/minga-bus/src/lib.rs:466`), `Runtime` (`crates/minga-node/src/runtime.rs:84`), `SandboxRuntime` (`crates/minga-sandbox/src/runtime.rs:136`).

## Layers

**Interface layer:**
- Purpose: Accept user intent
- Location: `crates/minga-cli`, `crates/minga-ctl`, `crates/minga-api`
- Contains: clap commands, axum/hyper handlers, Compose-to-ServiceSpec translation
- Depends on: state, scheduler, bus, compose, net, telemetry
- Used by: operators, docker CLI, MCP clients

**Control layer:**
- Purpose: Replicated desired state and placement
- Location: `crates/minga-state`, `crates/minga-scheduler`
- Contains: openraft state machine over redb, reconcile loop, placement
- Depends on: `minga-net` (state), bus/compose/net (scheduler)
- Used by: API, CLI manager runtime

**Messaging layer:**
- Purpose: Tenant-scoped events, KV and streams
- Location: `crates/minga-bus`
- Depends on: `minga-state` types, telemetry
- Used by: scheduler, node, egress, API, CLI

**Execution layer:**
- Purpose: Run workloads on a node
- Location: `crates/minga-node`, `crates/minga-sandbox`, `crates/minga-egress`, `crates/minga-net`
- Depends on: bus, state types, net, telemetry
- Used by: `minga worker` (and managers in single-tenant clusters)

## Data Flow

### Primary Request Path (deploy)

1. `minga deploy` loads Compose strictly (`crates/minga-compose/src/project.rs`) and translates it to Docker `ServiceSpec`s (`crates/minga-cli/src/deploy.rs`).
2. API authenticates the client cert, resolves caller/role/tenant (`crates/minga-api/src/auth.rs`), translates the spec (`crates/minga-api/src/translate.rs`).
3. Write becomes a `StateCommand` proposed to Raft; followers forward to the leader (`crates/minga-state/src/state_machine.rs`).
4. Leader's scheduler reconciles and places tasks (`crates/minga-scheduler/src/reconcile.rs`, `placement.rs`), writing placement to Raft and projecting per-node assignments to `MINGA_ASSIGN_<tenant>`.
5. Worker supervisor watches its assignment keys, starts containers/sandboxes (`crates/minga-node/src/supervisor.rs`, `containerd/runtime.rs`), and reports actual state to `MINGA_STATUS`.
6. API task views merge Raft desired state with JetStream actual state.

### Node liveness

1. Worker joins with a tenant-bound join token (`crates/minga-state/src/join_token.rs`, `crates/minga-node/src/registration.rs`).
2. Writes server-stamped leases to `MINGA_LEASES` (30 s expiry); the leader registers first sightings in Raft without overwriting operator labels.

### Logs and usage

1. Worker publishes log chunks on `minga.{tenant}.log.node.{node}.{task}` (`crates/minga-bus/src/subjects.rs`) into `MINGA_LOGS_<tenant>`.
2. Egress proxy emits usage events to tenant streams (`crates/minga-egress/src/budget.rs`, `proxy.rs`).

**State Management:**
- Persisted: redb files (`raft_log.redb`, `state.redb`) with JSON encoding and a one-byte `format_version` (`crates/minga-state/src/codec.rs`). Shape changes need a version bump + migration; frozen fixtures in `crates/minga-state/tests/fixtures/` guard this. All nodes must run the same version.
- Apply-rule versioning for Raft commands: `crates/minga-state/src/apply_rules.rs` (`docs/adr/0009-raft-apply-rule-versions.md`).

## Multi-Tenancy Model

- Tenant is first-class desired state; every stack, service, task, secret, config, network, volume, route, job and budget has one tenant (`docs/adr/0008-multi-tenancy.md`).
- Object IDs: `<tenant>.<name>` for non-default tenants (`Tenant::object_id` in `crates/minga-state/src/types.rs`); `default` keeps bare names.
- Identity: client cert `O=` carries tenant, `OU=` role (viewer, agent, deployer, admin); `O=*` is cluster operator (admin, not workload access).
- Cross-tenant references return 404; listings filter by tenant before paging.
- Every bus subject is `minga.{tenant}....`; build them only via `crates/minga-bus/src/subjects.rs`. Per-tenant buckets/streams (`MINGA_ASSIGN_<tenant>`, `MINGA_LOGS_<tenant>`). Workers get tenant-and-node scoped NATS credentials (`crates/minga-api/src/nats_credentials.rs`).
- One worker node = one tenant; scheduler hard-filters in `check_placeable` (`crates/minga-scheduler/src/placement.rs`). Managers run no tenant workloads once 2+ tenants exist.
- WireGuard mesh peers only within a tenant plus managers.
- Any change adding state, endpoint, bus subject or node-local resource must answer the ADR 0008 tenancy checklist.

## Key Abstractions

**StateCommand / StateResponse:**
- Purpose: The only mutations of replicated state
- Examples: `crates/minga-state/src/command.rs`
- Pattern: Command enum applied by the openraft state machine

**EventBus:**
- Purpose: Pub/sub, KV and stream access independent of NATS
- Examples: `crates/minga-bus/src/nats.rs`, `crates/minga-bus/src/memory.rs`
- Pattern: async trait with production and in-memory impl

**Runtime / SandboxRuntime:**
- Purpose: Container and sandbox execution backends
- Examples: `crates/minga-node/src/containerd/runtime.rs`, `crates/minga-sandbox/src/wasmtime_rt.rs`, `firecracker.rs`
- Pattern: trait + `MockRuntime` / `MockSandboxRuntime`

**TaskStatusReport / NodeStatusReport:**
- Purpose: Actual state (desired vs actual type split)
- Examples: `crates/minga-bus/src/lib.rs`

## Entry Points

**`minga` binary:**
- Location: `crates/minga-cli/src/main.rs`
- Triggers: `minga manager|worker|deploy|...`
- Responsibilities: wire all crates, start Raft, API, scheduler, NATS sidecar (`sidecar.rs`), supervisor, MCP server (`mcp.rs`)

**`minga-ctl` binary:**
- Location: `crates/minga-ctl/src/main.rs` (library in `lib.rs`)
- Triggers: operator commands (`cmd/service.rs`, `stack.rs`, `cluster.rs`, `upgrade.rs`, ...)
- Responsibilities: API client over HTTP or SSH transport

## Architectural Constraints

- **Threading:** tokio multi-threaded async runtime throughout; async traits via `async-trait`.
- **Global state:** Raft-replicated state machine is the single source of desired state; node-local secret store in `crates/minga-node/src/secrets.rs`.
- **Circular imports:** None (Cargo forbids). Dependency direction: cli -> api/scheduler/node -> bus -> state -> net.
- **Version lockstep:** wire frame has no schema revision; upgrade all nodes together.
- **Language split:** no FFI; Go components as separate processes behind versioned contracts.

## Anti-Patterns

### Hand-formatted bus subjects

**What happens:** building `format!("minga.{}...")` outside the helper module.
**Why it's wrong:** risks missing the tenant segment, breaking isolation and NATS permission scoping.
**Do this instead:** use helpers in `crates/minga-bus/src/subjects.rs`.

### Putting high-churn data in Raft

**What happens:** writing heartbeats/status through `StateCommand`.
**Why it's wrong:** overloads consensus; ADR 0006 moved workers off Raft.
**Do this instead:** publish to JetStream KV (`MINGA_STATUS`, `MINGA_LEASES`) via `EventBus`.

### Changing persisted shape without a version bump

**What happens:** renaming/removing a field in `crates/minga-state/src/types.rs`.
**Why it's wrong:** nodes refuse or misread data; fixtures fail.
**Do this instead:** for a rename, keep the old key readable with `#[serde(alias = "old_name")]`, or bump `format_version` and add a migration in `crates/minga-state/src/codec.rs`. Use `#[serde(default)]` only for added fields: it does not read the old key, so a renamed field's stored value would be dropped.

### 403 on cross-tenant lookup

**What happens:** returning forbidden for another tenant's object.
**Why it's wrong:** leaks existence.
**Do this instead:** return 404 (`crates/minga-api/src/error.rs`).

## Error Handling

**Strategy:** Typed errors per crate (`thiserror`-style enums), `anyhow` at the binary edge.

**Patterns:**
- Crate error types: `crates/minga-api/src/error.rs`, `crates/minga-state/src/error.rs`, `crates/minga-compose/src/error.rs`, `crates/minga-ctl/src/error.rs`, `BusError`, `RuntimeError`, `SandboxError`.
- Fail loudly on unknown config/compose keys and unreadable persisted data.

## Cross-Cutting Concerns

**Logging:** `crates/minga-telemetry/src/logging.rs` (tracing); metrics in `metrics.rs`; `/readyz` requires Raft leader + responding bus (`health.rs`, `serve.rs`).
**Validation:** strict Compose parsing (`crates/minga-compose`); API translation validation (`crates/minga-api/src/translate.rs`).
**Authentication:** mTLS client certs or API token (`crates/minga-api/src/auth.rs`); NATS JWT/nkeys credentials per tenant/node (`nats_credentials.rs`); workload identity tokens per tenant key (`crates/minga-egress/src/identity.rs`).

---

*Architecture analysis: 2026-11-29*
