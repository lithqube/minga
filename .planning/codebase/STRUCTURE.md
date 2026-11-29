# Codebase Structure

**Analysis Date:** 2026-11-29

## Directory Layout

```
minga/
├── Cargo.toml            # Workspace root; members = crates/*, shared [workspace.dependencies]
├── rust-toolchain.toml   # channel = stable (not pinned); minimum Rust 1.97 is `rust-version` in Cargo.toml
├── crates/
│   ├── minga-cli/        # `minga` binary: manager, worker, deploy, sidecar, MCP
│   ├── minga-ctl/        # `minga-ctl` operator CLI (lib + bin), src/cmd/ per command
│   ├── minga-api/        # Docker Engine API server, auth, translation
│   ├── minga-state/      # Raft (openraft + redb) state machine, types, codec
│   ├── minga-scheduler/  # Reconcile, placement, constraints, net assignment
│   ├── minga-bus/        # EventBus trait, NATS + memory impls, subjects
│   ├── minga-compose/    # Strict Compose model/parser
│   ├── minga-node/       # Worker supervisor, containerd/, netns, WireGuard
│   ├── minga-sandbox/    # wasmtime / firecracker sandboxes
│   ├── minga-net/        # CIDR, IPAM, overlay, DNS, WireGuard config
│   ├── minga-egress/     # Egress proxy, budgets, identity, cache
│   └── minga-telemetry/  # Logging, metrics, health endpoints
├── docs/                 # Design, architecture, ADRs, release notes, runbooks
│   ├── adr/              # 0001..0009 architecture decision records
│   ├── agents/           # issue-tracker.md (ticket format)
│   └── super-board/      # Board project + pre-flight docs, runs
├── scripts/              # Release check, systemd unit, env example, Talos setup
├── talos/                # Talos Linux manifests
├── site/                 # Astro marketing/docs site (separate JS project)
├── skills/minga/         # Agent skill for using Minga
├── Dockerfile, install.sh
└── .planning/            # GSD planning docs
```

## Directory Purposes

**`crates/<name>/src/`:**
- Purpose: Library code per crate; flat modules, `lib.rs` re-exports
- Key files: see table in `ARCHITECTURE.md`

**`crates/<name>/tests/`:**
- Purpose: Integration tests per crate (`common/` for shared helpers in `minga-bus`, `minga-ctl`)
- Key files: `crates/minga-cli/tests/deploy_e2e.rs`, `crates/minga-state/tests/format.rs`, `crates/minga-scheduler/tests/scheduler.rs`, `crates/minga-bus/tests/nats_*.rs`, `crates/minga-node/tests/containerd*.rs`, `netns*.rs`

**`crates/minga-state/tests/fixtures/`:**
- Purpose: Frozen persisted-format fixtures; fail build on shape change

**`crates/minga-compose/tests/fixtures/`:**
- Purpose: Compose sample files for loader tests

**`docs/adr/`:**
- Purpose: Settled decisions (language split, NATS bus, agent workloads, observability, API identity, workers leave Raft, WireGuard, multi-tenancy, apply-rule versions)

## Key File Locations

**Entry Points:**
- `crates/minga-cli/src/main.rs`: `minga` binary
- `crates/minga-ctl/src/main.rs`: `minga-ctl` binary

**Configuration:**
- `Cargo.toml`: workspace and dependency versions
- `rust-toolchain.toml`: toolchain
- `scripts/minga.env.example`, `scripts/minga.service`: deployment config examples

**Core Logic:**
- `crates/minga-state/src/state_machine.rs`, `command.rs`, `types.rs`, `codec.rs`
- `crates/minga-scheduler/src/reconcile.rs`, `placement.rs`
- `crates/minga-api/src/server.rs`, `handlers.rs`, `auth.rs`
- `crates/minga-bus/src/subjects.rs`, `nats.rs`
- `crates/minga-node/src/supervisor.rs`

**Testing:**
- `crates/*/tests/*.rs`, plus inline `#[cfg(test)] mod tests` in source files

## Naming Conventions

**Files:**
- snake_case module files: `state_machine.rs`, `join_token.rs`, `wasmtime_rt.rs`
- Test-only modules alongside source: `*_tests.rs` (e.g. `crates/minga-api/src/nats_credentials_jwt_server_tests.rs`)

**Directories:**
- Crates: `minga-<area>` kebab-case under `crates/`
- Submodule dirs for large areas: `crates/minga-node/src/containerd/`, `crates/minga-ctl/src/cmd/`

**ADRs:** `docs/adr/NNNN-kebab-title.md`

## Where to Add New Code

**New replicated state:**
- Type: `crates/minga-state/src/types.rs`; command variant: `command.rs`; apply: `state_machine.rs`
- Tests: `crates/minga-state/tests/format.rs` + new fixture
- Must carry tenant; answer ADR 0008 checklist

**New API endpoint:**
- Implementation: `crates/minga-api/src/handlers.rs`, route in `server.rs`, models in `models.rs`
- Tests: `crates/minga-api/tests/integration.rs`

**New bus subject / KV / stream:**
- Helper in `crates/minga-bus/src/subjects.rs` (tenant first); trait method in `lib.rs`; impl in both `nats.rs` and `memory.rs`

**New Compose key:**
- `crates/minga-compose/src/keys.rs` + `model.rs`; tests in `crates/minga-compose/tests/load.rs`

**New `minga` subcommand:** `crates/minga-cli/src/main.rs` (`enum Command`), logic in a sibling module
**New `minga-ctl` command:** `crates/minga-ctl/src/cmd/<name>.rs`, register in `cmd/mod.rs`; tests in `crates/minga-ctl/tests/`

**New crate:**
- `crates/minga-<area>/`; add deps via `workspace = true`, versions in root `[workspace.dependencies]`

**Utilities:**
- Network helpers: `crates/minga-net`; telemetry helpers: `crates/minga-telemetry`

## Special Directories

**`target/`:**
- Purpose: Cargo build output (per worktree; `CARGO_INCREMENTAL=0`)
- Generated: Yes
- Committed: No

**`site/dist/`, `site/node_modules/`:**
- Purpose: Site build output / deps
- Generated: Yes
- Committed: No

**`.claude/super-board/`:**
- Purpose: Board configs, wave locks, halt file shared by agents
- Generated: Partly
- Committed: Partly

---

*Structure analysis: 2026-11-29*
