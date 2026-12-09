# Coding Conventions — Minga

Mapped 2026-12-09 from HEAD `f4ba5bd33a92e7d564cbeec2b555cff385f277da`. Sources: `AGENTS.md`, `CONTRIBUTING.md`, root `Cargo.toml`, `rust-toolchain.toml`, `.github/workflows/ci.yml`, and representative files across all 12 crates in `crates/`.

## Project Shape

- Cargo workspace, resolver `2`, edition 2021, `rust-version = "1.97"` (root `Cargo.toml`). Toolchain pinned to `stable` with `rustfmt` + `clippy` components (`rust-toolchain.toml`).
- One crate per domain under `crates/`: `minga-cli`, `minga-ctl`, `minga-api`, `minga-bus`, `minga-compose`, `minga-state`, `minga-scheduler`, `minga-node`, `minga-net`, `minga-sandbox`, `minga-egress`, `minga-telemetry`. Shared dependency versions live only in root `[workspace.dependencies]` — per-crate version pins are discouraged (`CONTRIBUTING.md`).
- `minga-cli` holds the `minga` binary (clap `derive` CLI in `crates/minga-cli/src/main.rs`) plus the NATS sidecar; `minga-ctl` is the separate control-plane CLI with `src/cmd/` subcommand modules.

## Naming Patterns

- **Files/modules**: `snake_case` (`crates/minga-state/src/state_machine.rs`, `crates/minga-bus/src/subjects.rs`). One concern per file; `error.rs` per crate holds the crate's error enum.
- **Types**: `PascalCase` — structs/enums (`StateError`, `LoadOptions`, `MockRuntime`), traits (`Runtime` in `crates/minga-node/src/runtime.rs`, `EventBus` in `crates/minga-bus/src/lib.rs`).
- **Functions/variables**: `snake_case`. Constructors/helpers on error types are short free-standing helpers or `pub(crate) fn invalid(...)` builders (e.g. `ComposeError::invalid` in `crates/minga-compose/src/error.rs`).
- **Constants**: `SCREAMING_SNAKE_CASE` (`DEFAULT_NETWORK`, `AGENT_EXTENSION_KEY`, `EGRESS_EXTENSION_KEY` in `crates/minga-compose/src/lib.rs`).
- **Bus subjects / KV keys**: builder functions returning dotted strings, e.g. `node_status("acme", 1)` → `minga.acme.node.1.status` (`crates/minga-bus/src/subjects.rs`). Tenant is always a path segment.
- **Tests**: `snake_case` descriptive names, e.g. `wordpress_tutorial_stack`, `nats_connect_creates_streams`, `worker_acl_is_tenant_and_node_scoped`.
- **CLI**: clap derive — subcommands as enum variants with doc comments that become help text (`crates/minga-cli/src/main.rs`); flags use `#[arg(long, env = "MINGA_API_URL", default_value = ...)]`.

## Code Style

- **Formatting**: `cargo fmt --all` is mandatory; CI runs `cargo fmt --all --check`. No `rustfmt.toml` — default rustfmt settings.
- **Linting**: `cargo clippy --all-targets -- -D warnings` — zero warnings allowed, enforced in CI (`.github/workflows/ci.yml`, `quality` job). No workspace `[lints]` table; targeted `#[allow(...)]` / `#[cfg_attr(not(target_os = "linux"), allow(dead_code))]` attributes are used sparingly (e.g. `crates/minga-cli/src/main.rs:691`).
- **Imports**: grouped `std`, then external crates, then crate-local — standard rustfmt ordering.
- **Module docs**: every lib starts with `//!` explaining the module's role and pipeline (e.g. `crates/minga-compose/src/lib.rs`).
- **Error enums**: `thiserror` v2 derive (`#[derive(Debug, Error)]`, `#[error("...")]` with format args like `{path}: unknown key `{key}``). `#[from]` for wrapped sources (`Io(#[from] std::io::Error)` in `crates/minga-state/src/error.rs`). Multi-error collection via a newtype like `Errors(pub Vec<ComposeError>)` that implements `Display`/`Error` and `From<ComposeError>`.

## Error Handling

- Functions that can fail return `Result`; "no silent failures" is an explicit architecture principle (`CONTRIBUTING.md` principle 5). No `let _ =` or `.ok()` without a comment justifying it.
- Crate-local error enums via `thiserror`; `anyhow` is available in the workspace deps for top-level binary code. Errors carry structured context (paths, IDs) and, for tenancy, deliberately vague messages that never reveal another tenant's data (see `NameInUse` / `SubnetOverlap` in `crates/minga-state/src/error.rs`).
- Compose loading reports *all* problems at once (`Errors` collection) instead of failing on the first.
- **Unsafe**: rare — 13 `unsafe` blocks workspace-wide, each with a `// SAFETY:` comment (10 SAFETY markers found); `AGENTS.md` requires the `unsafe-checker` skill plus justification for any unsafe/FFI change.
- **Panics**: `unwrap()`/`expect()` appear only inside `#[cfg(test)]` modules in `src/` (e.g. `crates/minga-bus/src/subjects.rs` tests); production code propagates `Result`.

## Module / Pattern Conventions

- Library-first: each crate exposes `lib.rs` with `mod` declarations and selective `pub use` re-exports (see `crates/minga-compose/src/lib.rs`); binaries (`main.rs`) are thin.
- Trait-based seams for testability: `EventBus` trait with `MemoryBus` (in-memory) and `NatsBus` implementations (`crates/minga-bus/src/{lib,memory,nats}.rs`); `Runtime` trait with a production containerd impl and `MockRuntime` for tests (`crates/minga-node/src/runtime.rs`).
- Architecture invariants (from `AGENTS.md` / ADR 0001): hot path stays in Rust, no FFI language mixing; only desired state + placement go through Raft, telemetry goes through JetStream; Compose files deploy unchanged — unknown keys fail loudly; multi-tenancy on every bus subject, key, and endpoint.
- Async: tokio (`features = ["full"]`), `async-trait` for trait async methods, `tracing` for logs.

## Documentation Style

- `///` doc comments on all public items (2233 `///` lines across `src/`); `//!` module headers describing purpose and pipeline.
- Complex logic gets a comment explaining *why*, not *what* (`CONTRIBUTING.md`).
- ADRs in `docs/adr/` for non-obvious design decisions; deviating code must update the ADR's Implementation status in the same PR.
- `docs/` holds user-facing guides (architecture, cli, networking, troubleshooting, topologies, release notes).

## Git Conventions

- Commit and PR titles: `type(scope): subject` — e.g. `fix(bus): fence generation-0 tenants by exact generation (#252) (#345)`, `feat(agent): Phase 16 agent-ready operations (#114)` (`AGENTS.md` overrides the emoji super-board format). Observed types: `feat`, `fix`, `docs`, `test`, `chore`, `security`.
- First line imperative mood, ≤ 72 chars (`CONTRIBUTING.md`); body explains *why* when not obvious. One logical change per commit.
- AI-assistant use must be disclosed with a co-author trailer, e.g. `Generated by Mistral Vibe.` / `Co-Authored-By: Mistral Vibe <vibe@mistral.ai>`.
- Quality gate before every commit: `cargo fmt --all`, `cargo clippy --all-targets -- -D warnings`, `cargo test` (per-crate `cargo test -p <crate>` during lane work; `cargo test --workspace` at the merge gate).
- PRs are squash-merged to `main`; link issues with `Closes #123`; CI must be green before review.
