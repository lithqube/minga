# ARCHITECTURE — Minga (2026-12-09)

Minga is a **single-binary Rust orchestrator** (`minga`) that replaces Docker Swarm
for edge, on-prem, and air-gapped sites. One Cargo workspace (`crates/*`, version
`1.3.0-rc.2`, Rust 1.97, edition 2021) produces two binaries: `minga` (manager /
worker / deploy CLI) and `minga-ctl` (operator CLI).

## Pattern Overview

**Leader-elected control plane + event-bus data plane, compiled into one binary.**

The defining split (documented in `crates/minga-state/src/lib.rs` and
`crates/minga-bus/src/lib.rs`):

- **Desired state and placement go through Raft** (`minga-state`: openraft +
  redb, sharded Raft groups). Nodes, services, tasks, networks, volumes, secrets,
  configs live here.
- **Actual state and events go through the event bus** (`minga-bus`):
  NATS/JetStream in production, in-memory for tests. Task status reports, node
  heartbeats, lifecycle events, log chunks, and the manager-authored assignment
  projection (`$KV.MINGA_ASSIGN…`) live here.

Roles are selected by subcommand at process start (`crates/minga-cli/src/main.rs`):
`minga manager` runs scheduler + supervisor + API server; `minga worker` runs
only the supervisor. The same binary also implements client-side commands
(`deploy`, `validate`, `state`, `logs`, `image`, …).

## Layers

| Layer | Crate | Purpose | Depends on | Used by |
|---|---|---|---|---|
| Cluster state (Raft) | `minga-state` | `StateStore` over openraft+redb; Raft log (`log_store.rs`), state machine (`state_machine.rs`), command/codec, join tokens, apply rules | redb, openraft, bincode | api, scheduler, cli, node |
| Event bus | `minga-bus` | `EventBus` trait; `NatsBus` (JetStream + KV) and `MemoryBus`; subject namespace in `subjects.rs`; TLS in `tls.rs` | async-nats | api, scheduler, node, cli |
| Compose spec | `minga-compose` | Full Compose Specification parser/validator: YAML merge keys, interpolation, key checks, profiles, project model, agent/egress `x-` extensions | serde_yaml, indexmap | cli (deploy/validate), scheduler |
| Placement | `minga-scheduler` | Translate Compose `Project` → state entities; reconcile loop on Raft leader; spread placement, constraints, netassign, secrets | minga-state, minga-bus, minga-compose | cli (manager) |
| API | `minga-api` | Docker Engine API subset (REST, axum) + native auth; models, translate, handlers, server; NATS credential JWT issuer | axum, minga-state, minga-bus | cli (manager), minga-ctl |
| Node runtime | `minga-node` | Supervisor: reconciles local containers with `MINGA_ASSIGN` KV; `Runtime` trait with `ContainerdRuntime` (containerd gRPC in `containerd/`) and `MockRuntime`; registration, health, secrets, netns (Linux) | minga-bus, minga-state | cli (manager/worker) |
| Networking | `minga-net` | WireGuard mesh overlay, IPAM, DNS service discovery (`minga.local`), CIDR arithmetic; control-plane only (kernel application is in the deployment layer) | x25519-dalek | cli, node |
| Telemetry | `minga-telemetry` | Metrics (prometheus, global `METRICS`), `/healthz` `/readyz`, structured logging with correlation IDs | prometheus, tracing | all binaries |
| Agent sandbox | `minga-sandbox` | `SandboxRuntime` trait: WasmtimeRuntime (WASM), FirecrackerRuntime (Linux/KVM stub), warm pools | wasmtime | cli (`sandbox`, `agent`) |
| LLM egress | `minga-egress` | Reverse proxy with per-workload token/cost budgets, LRU response cache, secret redaction, per-sandbox tokens | axum, reqwest | cli (`egress`, `agent`) |
| Single binary | `minga-cli` | `minga` binary: clap subcommands (manager, worker, deploy, validate, state, net, wg, tls, secret, sandbox, egress, agent, mcp, logs, image); sidecar NATS with JWT auth | all of the above | — (entry point) |
| Operator CLI | `minga-ctl` | `minga-ctl` binary: contexts, stacks, services, secrets, images, doctor, health, metrics, upgrade, registry, change requests; transport = direct HTTP or SSH tunnel to Unix sockets | minga-api (client-side), config | — (entry point) |

Dependency direction is strictly inward: `minga-cli` is the only crate that depends
on (nearly) everything; leaf crates (`minga-state`, `minga-bus`, `minga-compose`,
`minga-net`, `minga-telemetry`) depend on nothing internal.

## Data Flow

**Deploy lifecycle (Compose file → running tasks):**

1. `minga deploy <stack> -f docker-compose.yml` (`minga-cli/src/main.rs`,
   `deploy.rs`) parses the file with `minga-compose::load` (interpolation,
   key validation, profile filtering) into a `Project`.
2. The CLI POSTs to the manager's Docker Engine API
   (`minga-api`, default `http://127.0.0.1:2375`, bearer token or mTLS).
3. `minga-scheduler::translate` converts the `Project` into `Service`,
   `Network`, `Secret`, … entities proposed to Raft via `minga-state::StateStore`.
4. On the Raft leader, `minga-scheduler::reconcile` reads desired services +
   current tasks, computes placement (`placement.rs`: spread strategy, capacity,
   `constraints.rs`), and writes deterministic task IDs back to Raft.
5. The scheduler projects assignments into `$KV.MINGA_ASSIGN.<tenant>.node.{id}.>`
   on the bus (`minga-bus`).
6. Each node's `minga-node::Supervisor` watches its assignment KV, and drives the
   local runtime (`ContainerdRuntime` via containerd gRPC: pull, create, start,
   `containerd/runtime.rs` + `oci.rs`) to match desired vs. actual.
7. The supervisor publishes actual task status back to JetStream
   (`minga.<tenant>.task.{id}.status`, log chunks to `minga.<tenant>.log.…`),
   which the API server and `minga logs` / `minga-ctl` read.
8. Node liveness is `$KV.MINGA_LEASES…`; the manager reads leases and node status
   events to maintain the node list. `/readyz` reflects Raft leader + bus
   connectivity (`minga-telemetry`).

**Node join:** worker enrolls with a join token (`minga-state::join_token`),
registers (`minga-node::registration`), announces itself on the bus
(`NodeMembership::start` in `main.rs`), and receives WireGuard overlay config
(`minga-net`) to join the 10.200.0.0/16 mesh.

## Key Abstractions

- **`StateStore`** (`minga-state`) — the single interface to cluster desired
  state; wraps the openraft instance; only desired state + placement go through it.
- **`EventBus` trait** (`minga-bus`) — `MemoryBus` for tests, `NatsBus`
  (JetStream streams + KV buckets per tenant) for production; all consumers
  program against the trait.
- **`Runtime` trait** (`minga-node::runtime`) — `ContainerdRuntime` vs.
  `MockRuntime`, so the supervisor is testable without containerd.
- **`SandboxRuntime`** (`minga-sandbox`) — Wasmtime / Firecracker / mock, wrapped
  by `WarmPool`.
- **Subject namespace** (`minga-bus/src/subjects.rs`) — all NATS subjects derived
  from `minga.<tenant>.…` templates; KV buckets for assignments, leases, status.
- **Docker API translation** (`minga-api::translate`) — bidirectional mapping
  between Docker Engine API models and `minga-state::types`, letting stock
  `docker stack deploy` work unchanged.

## Entry Points

- `crates/minga-cli/src/main.rs` (~3,970 lines) — `minga` binary. Clap
  `Command` enum: `Manager`, `Worker`, `Validate`, `Deploy`, `State`, `Net`,
  `Wg`, `Tls`, `Secret`, `Api` (retired), `MigrateV1`, `Sandbox`, `Egress`,
  `Agent`, `Mcp`, `Logs`, `Image`. `Manager` starts `ApiServer`
  (`minga-api/src/server.rs`), `Scheduler` (`minga-scheduler`), and
  `Supervisor` (`minga-node`); `Worker` starts only the supervisor.
- `crates/minga-ctl/src/main.rs` + `src/cmd/` — `minga-ctl` binary. Global flags
  `--context`, `-o/--output`, `--json`, `--quiet`, `--debug`; subcommands:
  `context`, `stack`, `service`, `secret`, `image`, `info`, `change`, `doctor`,
  `upgrade`, `health`, `metrics`, `registry`, `manager`, `node`, `network`,
  `config`, … Transport (`transport.rs`) is direct HTTP or an SSH tunnel to
  Unix sockets in a 0700 dir (no local TCP port).
- Library crates expose `lib.rs` APIs used by both binaries and by integration
  tests (`crates/*/tests/`).

## Error Handling

- `thiserror` everywhere; per-crate error types (`minga-state::error`,
  `minga-compose::ComposeError`/`Errors` which reports *all* problems at once,
  `minga-ctl::error::CtlError`).
- `minga-api/src/error.rs` maps internal errors to Docker-style HTTP responses so
  `docker` CLI surfaces meaningful messages; `minga-api/src/handlers.rs` is the
  boundary where state errors become API errors.
- `minga-node/src/failure.rs` classifies task failures for the supervisor loop.
- Process-level: CLI commands return `ExitCode::FAILURE` with `eprintln!` on
  startup failures (bus connect, state open, API bind).
- Validation is fail-closed by design in several places (e.g. manager refuses
  tokenless API beyond loopback — see tests in `main.rs`).

## Cross-Cutting Concerns

- **Multi-tenancy** — every bus subject and state record is tenant-scoped
  (`minga.<tenant>.…`); API identities, NATS permissions/quotas, and worker
  enrollment are tenant-bound (ADR-0008). `bus::configure_tenants` on the manager.
- **Security / PKI** — cluster CA and node certs for Raft mTLS (`minga tls`),
  WireGuard X25519 keys (`minga wg`, `minga-net::wireguard`), NATS JWT
  credentials issued by the API server (`nats_credentials.rs`, nkeys/nats-jwt-rs),
  join tokens (`minga-state::join_token`), node-local secret store (`minga secret`,
  `minga-node::secrets`), egress secret redaction (`minga-egress::redact`).
- **Observability** — `minga-telemetry`: global `METRICS` (prometheus),
  `/metrics`, `/healthz`, `/readyz` (Raft leader + bus connectivity), structured
  tracing with correlation IDs (`logging.rs`). `minga-ctl doctor/health/metrics`
  consume these.
- **Networking** — WireGuard overlay mesh (10.200.0.0/16), per-network /24
  subnets from 10.100.0.0/16, deterministic task IPs, DNS under `minga.local`,
  Linux netns rules in `minga-node/src/netns*.rs`.
- **Agent workloads** — Compose `x-agent`/`x-egress` extensions
  (`minga-compose::agent`), sandboxes (`minga-sandbox`), LLM egress proxy
  (`minga-egress`), MCP server over stdio (`minga-cli/src/mcp.rs`), change
  requests inspected via `minga-ctl change`.
- **Offline / air-gapped** — containerd pull with offline operation, local
  state backup/restore (`minga state export/import`), sidecar NATS
  (`minga-cli/src/sidecar.rs`).
- **Testing** — per-crate `tests/` dirs (integration, some with testcontainers
  for NATS); `MemoryBus`/`MockRuntime`/`MockSandboxRuntime` for unit tests;
  `crates/minga-cli/tests/deploy_e2e.rs` covers the deploy path end to end.
