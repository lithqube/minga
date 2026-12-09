# STRUCTURE — Minga codebase (2026-12-09)

## Directory Layout

```
minga/                              # workspace root (Cargo.toml: members = crates/*)
├── Cargo.toml                      # workspace + shared [workspace.dependencies]
├── Cargo.lock
├── README.md  CHANGELOG.md  LICENSE  Dockerfile  install.sh
├── crates/                         # all Rust code; one crate per concern
│   ├── minga-api/                  # Docker Engine API subset (REST) + gRPC, axum
│   │   ├── build.rs
│   │   ├── src/  lib.rs server.rs handlers.rs models.rs translate.rs
│   │   │         auth.rs error.rs nats_credentials.rs (+ jwt tests)
│   │   └── tests/integration.rs
│   ├── minga-bus/                  # EventBus trait; NATS/JetStream + in-memory
│   │   ├── src/  lib.rs nats.rs memory.rs subjects.rs tls.rs
│   │   ├── examples/  tests/ (nats_*.rs)
│   ├── minga-cli/                  # the `minga` binary (manager/worker/CLI)
│   │   ├── src/  main.rs (~4k lines, clap Command enum)
│   │   │         bus.rs deploy.rs state.rs sidecar.rs mcp.rs private.rs
│   │   └── tests/ (deploy_e2e.rs, phase0.rs, …)
│   ├── minga-compose/              # Compose Spec parser/validator
│   │   ├── src/  lib.rs model.rs project.rs keys.rs interpolate.rs error.rs agent.rs
│   │   └── tests/ (load.rs, fixtures/)
│   ├── minga-ctl/                  # the `minga-ctl` operator binary
│   │   ├── src/  main.rs lib.rs
│   │   │         api.rs transport.rs config.rs state.rs error.rs output.rs view.rs
│   │   │         cmd/ (context stack service secret image info change doctor
│   │   │               upgrade health metrics registry cluster report usage apply_rules)
│   │   └── tests/ (api.rs client.rs context.rs cluster.rs …)
│   ├── minga-egress/               # LLM egress proxy (budgets, cache, redaction)
│   │   └── src/  lib.rs proxy.rs budget.rs cache.rs redact.rs identity.rs routes.rs
│   ├── minga-net/                  # WireGuard overlay, IPAM, DNS (control plane)
│   │   ├── src/  lib.rs wireguard.rs overlay.rs ipam.rs dns.rs dns_server.rs cidr.rs
│   │   └── tests/
│   ├── minga-node/                 # node supervisor; containerd runtime
│   │   ├── src/  lib.rs supervisor.rs runtime.rs agent.rs registration.rs
│   │   │         health.rs failure.rs secrets.rs wireguard.rs
│   │   │         netns.rs netns_rules.rs        (Linux only)
│   │   │         containerd/ (mod.rs runtime.rs oci.rs proto.rs — gRPC client)
│   │   │   └── tests/ (containerd_*.rs, netfilter_preflight.rs, …)
│   ├── minga-sandbox/              # agent sandboxes: wasmtime + Firecracker pools
│   │   └── src/  lib.rs runtime.rs wasmtime_rt.rs firecracker.rs pool.rs
│   ├── minga-scheduler/            # placement: translate Compose → Raft, reconcile loop
│   │   ├── src/  lib.rs translate.rs reconcile.rs placement.rs constraints.rs
│   │   │         isolation.rs netassign.rs secrets.rs
│   │   └── tests/ (scheduler.rs, pipeline.rs)
│   ├── minga-state/                # cluster state: openraft + redb (Raft)
│   │   ├── src/  lib.rs store.rs state_machine.rs log_store.rs command.rs codec.rs
│   │   │         types.rs error.rs apply_rules.rs join_token.rs network.rs
│   │   └── tests/ (single_node.rs multi_node.rs raft_tls.rs format.rs, fixtures/)
│   └── minga-telemetry/            # metrics, /healthz /readyz, structured logging
│       └── src/  lib.rs metrics.rs health.rs logging.rs serve.rs
├── docs/                           # user + design docs
│   ├── architecture.md design.md networking.md cli.md troubleshooting.md backup.md
│   ├── topologies.md agent-plane-roadmap.md agent-usage.md minga-ctl-plan.md
│   ├── production-readiness-plan.md sandbox-host-capabilities-plan.md benchmark.md
│   ├── release-*.md  talos-deployment.md hetzner-arm-staging.md
│   ├── adr/  0001…0009-*.md        # architecture decision records
│   ├── research/  (nats/code-mode/nevia evaluations)
│   └── agents/  super-board/
├── scripts/                        # ops scripts
│   ├── check-release-archive.sh  nats-upgrade-proof.sh
│   ├── minga.env.example  minga.service  setup-talos-minga.sh
├── talos/                          # Talos single-node install manifests
│   ├── single-node.yaml  provision-secret.yaml  preload-images.yaml
├── .github/workflows/              # ci.yml  pages.yml  release.yml
├── .planning/                      # GSD project state (PROJECT.md, ROADMAP.md, …)
│   └── codebase/                   # ← these documents live here
└── target/                         # cargo build output (gitignored)
```

## Directory Purposes

- `crates/` — the entire Rust workspace; one crate per architectural concern
  (see ARCHITECTURE.md layer table). Each crate has `src/` and usually `tests/`.
- `docs/` — markdown documentation: `architecture.md` (design overview),
  `adr/` (decision records 0001–0009), `release-*.md` per release, plus research
  notes and agent-plane plans.
- `scripts/` — shell helpers and systemd/env templates for install and ops.
- `talos/` — Talos Linux manifests for the validated single-node deployment.
- `.github/workflows/` — CI (`ci.yml`), docs pages (`pages.yml`), releases (`release.yml`).
- `.planning/` — GSD workflow state; `codebase/` holds this mapping.
- `target/` — build artifacts, not source.

## Key File Locations

- **Entry points:** `crates/minga-cli/src/main.rs` (`minga` binary, clap `Command`),
  `crates/minga-ctl/src/main.rs` (`minga-ctl` binary, `Command` enum + `src/cmd/`).
- **Config:** workspace root `Cargo.toml` (`[workspace.dependencies]` pins every
  external crate version); `scripts/minga.env.example`, `scripts/minga.service`;
  `minga-ctl` contexts in `crates/minga-ctl/src/config.rs`.
- **Core logic:** `crates/minga-state/src/store.rs` (StateStore/Raft),
  `crates/minga-bus/src/nats.rs` (JetStream/KV), `crates/minga-scheduler/src/reconcile.rs`
  (manager loop), `crates/minga-node/src/supervisor.rs` + `containerd/runtime.rs`
  (worker loop), `crates/minga-api/src/server.rs` + `handlers.rs` (REST API),
  `crates/minga-compose/src/project.rs` (Compose loading).
- **Testing:** `crates/<crate>/tests/` per crate; mocks via `MemoryBus`,
  `MockRuntime`, `MockSandboxRuntime`; e2e deploy in `crates/minga-cli/tests/deploy_e2e.rs`;
  NATS integration via testcontainers in `crates/minga-bus/tests/`.
- **Docs:** `docs/architecture.md`, `docs/adr/`, `docs/cli.md`, `README.md`.

## Naming Conventions

- Crates: `minga-<concern>` (kebab-case), e.g. `minga-state`, `minga-ctl`.
- Binaries: `minga` and `minga-ctl` (declared via `[[bin]]` in `minga-cli`/`minga-ctl` Cargo.toml).
- Modules: snake_case files; traits named by role (`EventBus`, `Runtime`,
  `SandboxRuntime`, `StateStore`); implementations suffixed by backend
  (`NatsBus`/`MemoryBus`, `ContainerdRuntime`/`MockRuntime`, `WasmtimeRuntime`/`FirecrackerRuntime`).
- NATS subjects: `minga.<tenant>.{node|task|log|ctl}.…` templates in
  `crates/minga-bus/src/subjects.rs`; KV buckets `MINGA_ASSIGN`, `MINGA_LEASES`, `MINGA_STATUS_*`.
- Error types: `thiserror` enums per crate (`CtlError`, `ComposeError`); `Errors`
  collects multiple Compose validation problems.
- Tests: integration tests in `tests/`, unit tests inline (`#[cfg(test)]`, e.g.
  `sidecar_jwt_tests.rs`, `nats_credentials_jwt_server_tests.rs`).

## Where to Add New Code

- New control-plane resource or state change → `minga-state` (`types.rs`,
  `command.rs`, `apply_rules.rs`) plus API handlers in `minga-api/src/handlers.rs`.
- New bus event/stream/KV → subject helper in `minga-bus/src/subjects.rs` and
  publish/consume via the `EventBus` trait (implement in both `nats.rs` and `memory.rs`).
- New `minga` subcommand → `Command` enum in `crates/minga-cli/src/main.rs` + a
  module (`deploy.rs`, `state.rs`, …).
- New `minga-ctl` subcommand → `crates/minga-ctl/src/cmd/<area>.rs` + variant in
  `Command` in `main.rs`.
- New Compose key/extension → `minga-compose` (`keys.rs`, `model.rs`, `project.rs`,
  `agent.rs` for `x-` extensions).
- New placement rule → `minga-scheduler` (`placement.rs`, `constraints.rs`,
  `isolation.rs`).
- New runtime/sandbox backend → implement the trait in `minga-node/src/runtime.rs`
  or `minga-sandbox/src/runtime.rs`.
- New metric/health signal → `minga-telemetry` (`metrics.rs`, `health.rs`).
- Docs/ADR for any non-obvious decision → `docs/adr/0NNN-….md`.

## Special Directories

- `crates/minga-node/src/containerd/` — hand-rolled containerd gRPC client
  (`proto.rs`, `oci.rs` 1,293 lines, `runtime.rs` 2,301 lines); the largest
  single subsystem (~80k lines total across all crates).
- `crates/minga-cli/src/main.rs` — oversized entry point (~3,970 lines) hosting
  all `minga` subcommands and inline auth-refusal tests.
- `crates/*/tests/` — heavy integration testing, incl. testcontainers-based NATS
  cluster tests (`minga-bus/tests/nats_cluster.rs`).
- `talos/` + `scripts/setup-talos-minga.sh` — validated single-node Talos install.
- `docs/research/` — evaluation notes (NATS, code-mode, Nevia) behind ADRs.
- `.planning/` — GSD workflow artifacts (not shipped); `codebase/` is this map.
- `target/`, `.ruff_cache/`, `.DS_Store` — build/tooling artifacts, ignore.
