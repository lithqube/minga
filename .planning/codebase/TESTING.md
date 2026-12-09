# Testing Patterns — Minga

Mapped 2026-12-09 from HEAD `f4ba5bd33a92e7d564cbeec2b555cff385f277da`. Sources: `CONTRIBUTING.md`, `.github/workflows/ci.yml`, `tests/` dirs and `#[cfg(test)]` modules across all crates in `crates/`.

## Test Framework

- **Runner**: built-in `cargo test` — no external runner. Async tests use `#[tokio::test]` (578 occurrences); some e2e tests use `#[tokio::test(flavor = "multi_thread", worker_threads = 2)]` (e.g. `crates/minga-cli/tests/deploy_e2e.rs`). Sync tests use `#[test]` (884 occurrences). Total ~1460 test attributes workspace-wide.
- **Assertion lib**: standard library only — `assert_eq!`, `assert!`, `expect_err(...)` for `Result` error assertions (no testify/proptest). `unwrap()`/`expect()` are used freely inside tests.
- **Run commands**:
  - `cargo test --workspace` — full suite, merge gate and CI `quality` job.
  - `cargo test -p <crate>` — per-crate during development (`AGENTS.md`: test only the crates a lane touches).
  - `cargo test -p minga-bus` — the dedicated NATS CI matrix job (v2.14.10 and v2.15.3).
  - `cargo test -p minga-bus --test nats_integration -- --nocapture` — single integration binary with output.
  - `cargo test -p minga-node --test containerd --test containerd_client` with `MINGA_REQUIRE_CONTAINERD=1` — daemon-backed suites (Linux + containerd).

## Test File Organization

- **Unit tests**: inline `#[cfg(test)] mod tests { use super::*; ... }` at the bottom of source files — 110 such modules across `crates/*/src` (e.g. `crates/minga-bus/src/subjects.rs`, `crates/minga-api/src/auth.rs`). Test-only helper files sometimes live beside the code with a `_tests.rs` suffix (`crates/minga-api/src/nats_credentials_jwt_server_tests.rs`, `crates/minga-cli/src/sidecar_jwt_tests.rs`).
- **Integration tests**: `tests/` directory per crate, one file per concern:
  - `crates/minga-bus/tests/`: `nats_integration.rs`, `nats_cluster.rs`, `nats_tls.rs`, `nats_upgrade.rs`, `nats_legacy_upgrade.rs`, `nats_consumer_cap.rs`, `nats_lease_expiration.rs`, `nats_runtime.rs`, `nats_stream_update.rs`, plus shared `tests/common/mod.rs`.
  - `crates/minga-ctl/tests/`: `api.rs`, `writes.rs`, `rollback_race.rs`, `revision_save_failure.rs`, `ssh.rs`, … plus `tests/common/mod.rs` (in-process cluster harness).
  - `crates/minga-cli/tests/`: `deploy_e2e.rs`, `state_e2e.rs`, `validate.rs`, `gpu_deploy_placement.rs`, …
  - `crates/minga-compose/tests/load.rs` + `tests/fixtures/*.yaml` (wordpress.yaml, edge-ai.yaml, unsupported-hardening-keys.yaml).
  - `crates/minga-state/tests/`: `single_node.rs`, `multi_node.rs`, `raft_tls.rs`, `format.rs` + `tests/fixtures/v2…v14` (state format versions).
  - `crates/minga-node/tests/`: `containerd*.rs`, `netns*.rs`, `wireguard_netns.rs`, `netfilter_preflight.rs`.
  - `crates/minga-scheduler/tests/`: `scheduler.rs`, `pipeline.rs`; `crates/minga-api/tests/integration.rs`; `crates/minga-net/tests/dns_tcp_limits.rs`.
- **Shared helpers**: `tests/common/mod.rs` per crate — `mod common;` at the top of each integration test file.

## Test Patterns

- **Unit**: pure-function tests on formatters/builders/validators, e.g. subject formatting in `crates/minga-bus/src/subjects.rs`, error display in `crates/minga-compose/src/error.rs`.
- **Integration (in-process)**: spin up real components on ephemeral ports — `minga-ctl/tests/common/mod.rs` builds a real `StateStore` (openraft + redb in a `tempfile::TempDir`), `MemoryBus`, a registered node, and a token-protected `minga_api::ApiServer`; `minga-cli/tests/deploy_e2e.rs` drives the *real* `minga` binary (via `std::process::Command`) against a real API server and asserts on the state store, not printed output.
- **Integration (external services)**:
  - NATS/JetStream: `crates/minga-bus/tests/common/mod.rs` provides `nats_url()` — uses `MINGA_TEST_NATS_URL` if set, otherwise starts `nats:2.15.3-alpine` via **testcontainers** (shared `OnceCell<Mutex<Option<Weak<NatsServer>>>>` so one container serves all tests). `MINGA_REQUIRE_NATS=1` turns an unavailable server into a hard failure instead of a silent skip (fail-closed; CI sets it). Tests that mutate shared streams take a `static NATS_TEST_LOCK: tokio::sync::Mutex<()>` serial lock (`nats_integration.rs`) or a `SERIAL` lock (`nats_legacy_upgrade.rs`) because concurrent stream setup times out under CI load. Timeouts wrap waits: `tokio::time::timeout(Duration::from_secs(10), stream.next())`.
  - containerd: `MINGA_REQUIRE_CONTAINERD=1` makes a missing daemon fail instead of skip; preloaded images `redis:8.10.2-alpine`, `busybox:latest`, `nginx:1.27`.
- **E2E**: `deploy_e2e.rs` / `state_e2e.rs` run the compiled binary end-to-end (Compose → API → Raft → scheduler → placement) with `multi_thread` tokio flavor.

## Mocking & Fixtures

- **Trait seams instead of mock libraries**: `EventBus` trait with `MemoryBus` for tests (`crates/minga-bus/src/memory.rs`); `Runtime` trait with `MockRuntime` simulating container lifecycle (`crates/minga-node/src/runtime.rs:257`). No mockall/mockito dependency.
- **Fixtures**: YAML files in `crates/minga-compose/tests/fixtures/`; versioned state snapshots in `crates/minga-state/tests/fixtures/v2…v14` for format-upgrade tests. Fixture loading via `PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures").join(name)`.
- **Temp dirs**: `tempfile::TempDir` (workspace dep) for state-store dirs in harnesses.
- **Env-var switches**: `MINGA_TEST_NATS_URL`, `MINGA_REQUIRE_NATS`, `MINGA_NATS_SERVER_BIN`, `MINGA_REQUIRE_CONTAINERD` control external-service behavior — tests skip gracefully when the service is absent locally, but fail closed under `MINGA_REQUIRE_*` in CI.

## Coverage Approach

- No coverage tool (tarpaulin/llvm-cov) wired into CI — the quality gate is `cargo fmt --all --check` + `cargo clippy --all-targets -- -D warnings` + `cargo test --workspace` plus the separate NATS matrix job (v2.14.10, v2.15.3) and the NATS store-upgrade job (2.10.22 → current), all in `.github/workflows/ci.yml`.
- Policy from `CONTRIBUTING.md`: new features need tests; bug fixes need a regression test (e.g. `test(egress): pin the ten-minute upstream header timeout (#294)`).
- CI pins actions to full commit SHAs and pins `nats-server` downloads by SHA-256 from the release `SHA256SUMS`, so a replaced archive fails before extraction.
