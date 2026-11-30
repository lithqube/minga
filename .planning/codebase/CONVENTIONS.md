# Coding Conventions

**Analysis Date:** 2026-11-29

## Naming Patterns

**Files:**
- snake_case module files: `crates/minga-scheduler/src/netassign.rs`, `crates/minga-node/src/supervisor.rs`
- Crates are `minga-<area>` under `crates/` (`minga-api`, `minga-bus`, `minga-state`, ...)
- Integration test files name the subsystem or scenario: `crates/minga-bus/tests/nats_tls.rs`, `crates/minga-cli/tests/deploy_e2e.rs`

**Functions:**
- snake_case, verb-first (`upsert_node`, `create_tenant`, `nats_url`)
- Test fns describe behaviour, no `test_` prefix: `budget_new`, `budget_consume` (`crates/minga-egress/src/budget.rs`)

**Variables:**
- snake_case; `_`-prefixed fields hold RAII guards kept alive for drop (`_server`, `_lock`, `_container` in `crates/minga-bus/tests/nats_integration.rs`)

**Types:**
- UpperCamelCase; error enums named `<Area>Error` (`ApiError`, `SupervisorError`, `WgError`, `NetAssignError`, `SandboxError`)

## Code Style

**Formatting:**
- rustfmt defaults (no `rustfmt.toml`); toolchain pinned to stable with rustfmt+clippy in `rust-toolchain.toml`
- CI enforces `cargo fmt --all --check` (`.github/workflows/ci.yml`)

**Linting:**
- `cargo clippy --all-targets -- -D warnings` (CI + pre-commit per `AGENTS.md`). No `clippy.toml`, no crate-level `#![deny]` attributes; warnings are errors via the flag.
- Any `unsafe` block needs a `// SAFETY:` comment (`AGENTS.md`).

## Import Organization

**Order:**
1. `std::` imports
2. External crates (`futures`, `tokio`, ...)
3. Workspace crates (`minga_bus::...`) and `crate::`/`super::`

Groups separated by a blank line (see `crates/minga-bus/tests/nats_integration.rs`).

**Path Aliases:**
- None. Shared dependency versions live in root `Cargo.toml` `[workspace.dependencies]`; crates use `dep = { workspace = true }`.

## Error Handling

**Patterns:**
- Library crates define typed errors with `thiserror` (v2):
```rust
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("{0}")]
    BadRequest(String),
    #[error("{0}")]
    NotFound(String),
    ...
}
```
  (`crates/minga-api/src/error.rs`, which maps variants to HTTP status codes and Docker-compatible `{"message": ...}` bodies.)
- `anyhow` is a dependency only of `crates/minga-net` and `crates/minga-state`; prefer a typed `thiserror` enum for new public APIs.
- Fail loudly, never skip: unknown compose keys are errors, unsupported features are refused (e.g. internal networks, commit a7a2858).
- Cross-tenant references return 404 (`ApiError::NotFound`), never 403 (`docs/adr/0008-multi-tenancy.md`).
- In tests, `expect("why")` / `unwrap_or_else(|e| panic!("... {e}"))` with context.

## Logging

**Framework:** `tracing`

**Patterns:**
- Structured fields, not interpolation: `tracing::warn!(tenant = tenant_id, %error, "skipping malformed usage record");` (`crates/minga-bus/src/nats.rs`)
- Always include the tenant field where a tenant is in scope.

## Comments

**When to Comment:**
- Explain why, briefly. Tie workarounds to issue numbers (`#206`, `plan 14-04`).

**Doc comments:**
- Every crate has a `//!` header describing purpose and architecture (`crates/minga-state/src/lib.rs`), often with a `no_run` doctest example.
- Public items get `///` docs; integration test files start with `//!` stating prerequisites and the exact run command.

## Function Design

**Size:** No enforced limit; keep hot-path code (per packet/request/sandbox) in Rust, no FFI (`docs/adr/0001-language-split.md`).

**Parameters:** Concrete types; async via `tokio`.

**Return Values:** `Result<T, <Crate>Error>`; `Option` for "not available" in test helpers.

## Module Design

**Exports:** Crate root re-exports main types (`minga_bus::{EventBus, LogEntry, NatsBus}`, `minga_state::StateStore`).

**Barrel Files:** `lib.rs` acts as the barrel; no separate `prelude`.

**Architecture rules that shape code:**
- Only desired state and placement go through Raft (`minga-state`); heartbeats, task status, run steps go through JetStream (`minga-bus`).
- Every bus subject and key carries the tenant id.
- Commits/PR titles: `type(scope): subject` (e.g. `fix(state): ... (#241)`).

---

*Convention analysis: 2026-11-29*
