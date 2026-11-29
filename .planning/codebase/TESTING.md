# Testing Patterns

**Analysis Date:** 2026-11-29

## Test Framework

**Runner:**
- Built-in `cargo test` (libtest); async tests with `#[tokio::test]`
- Config: none beyond `Cargo.toml`; CI in `.github/workflows/ci.yml`

**Assertion Library:**
- std `assert!`, `assert_eq!`, `expect`

**Support crates (root `[workspace.dependencies]`):**
- `tempfile` 3 - temp dirs for redb/state
- `testcontainers` 0.23 - starts NATS in Docker when no server is configured

**Run Commands:**
```bash
cargo test -p <crate>                 # Per lane: only crates you touched
cargo test --workspace                # Merge gate only
cargo test -p minga-bus --test nats_integration -- --nocapture
```
No coverage tooling.

## Test File Organization

**Location:**
- Unit tests inline: `#[cfg(test)] mod tests { use super::*; ... }` at file bottom (~93 files)
- Integration tests: `crates/<crate>/tests/*.rs`, shared helpers in `tests/common/mod.rs` (`crates/minga-bus/tests/common/mod.rs`)

**Structure:**
```
crates/minga-bus/tests/      nats_*.rs + common/mod.rs
crates/minga-state/tests/    single_node.rs, multi_node.rs, raft_tls.rs, format.rs
crates/minga-api/tests/      integration.rs
crates/minga-cli/tests/      deploy_e2e.rs, state_e2e.rs, validate.rs, ...
crates/minga-ctl/tests/      client.rs, health.rs, ops_loop.rs, ...
crates/minga-node/tests/     containerd*.rs, netns*.rs, wireguard_netns.rs, netfilter_preflight.rs
crates/minga-scheduler/tests/ scheduler.rs, pipeline.rs
crates/minga-net/tests/      dns_tcp_limits.rs
```

## Test Structure

**Suite Organization:**
```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_new() {
        let b = Budget::new(1000, Duration::from_secs(60));
        assert_eq!(b.remaining(), 1000);
    }
}
```
(`crates/minga-egress/src/budget.rs`)

**Patterns:**
- Integration files open with a `//!` header listing prerequisites, what is proven, and the exact run command (`crates/minga-node/tests/netns.rs`).
- Shared external resources are serialized with a static lock: `static NATS_TEST_LOCK: tokio::sync::Mutex<()>` and the guard held in a test struct.
- Teardown via RAII (drop of container / server / tempdir guards).
- Multi-tenancy: API tests create tenants (`create_tenant`) and use `DEFAULT_TENANT_ID`; new endpoints need a cross-tenant 404 test.

## Mocking

**Framework:** None (no mockall/wiremock). Prefer real dependencies: real NATS, real redb in tempdirs, real containerd, real netns.

**Patterns:** Trait boundaries (e.g. `EventBus`) allow in-crate fakes where needed; otherwise spin up the real thing.

**What to Mock:** Nothing external by default.

**What NOT to Mock:** NATS/JetStream, Raft/redb, kernel networking.

## External-dependency tests (skip vs fail closed)

Rule: tests skip with `eprintln!("skipping: ...")` when the dependency is absent, unless a `MINGA_REQUIRE_*` var is set, then they panic. CI sets these so suites are never silently skipped.

| Suite | Needs | Env vars |
|---|---|---|
| `crates/minga-bus/tests/nats_*.rs` | nats-server with JetStream, or Docker (testcontainers `nats:2.15.3-alpine`) | `MINGA_TEST_NATS_URL`, `MINGA_REQUIRE_NATS=1`, `MINGA_NATS_SERVER_BIN` |
| `crates/minga-bus/tests/nats_upgrade.rs` | `#[ignore]`; driven by `scripts/nats-upgrade-proof.sh` (2.10.22 to current) | `MINGA_TEST_NATS_URL` |
| `crates/minga-node/tests/containerd*.rs` | root + containerd daemon, private registry for pull | `MINGA_REQUIRE_CONTAINERD`, `MINGA_CONTAINERD_SOCKET`, `MINGA_TEST_REGISTRY_IMAGE/USER/PASSWORD` |
| `crates/minga-node/tests/netns.rs`, `wireguard_netns.rs` | root, Linux, iproute2, iptables, nft, python3 | `MINGA_REQUIRE_NETNS` |
| `crates/minga-api/tests/integration.rs` | some cases use Docker | `DOCKER_HOST` |

Helper: `crates/minga-bus/tests/common/mod.rs` (`nats_url()` returns `Option<Arc<NatsServer>>`, `unavailable()` decides skip vs panic).

Local note: port 4222 on the dev machine may belong to another project; run a dedicated `nats-server -js -p <port>` and point `MINGA_TEST_NATS_URL` at it.

Run root suites: `sudo -E env "PATH=$PATH" MINGA_REQUIRE_NETNS=1 cargo test -p minga-node --test netns --test wireguard_netns -- --nocapture`

Slow proofs are `#[ignore = "reason"]` (e.g. `crates/minga-node/src/registration.rs` 60-second Raft proof).

## CI jobs (`.github/workflows/ci.yml`)

- `quality`: fmt check, clippy `-D warnings`, `cargo test --workspace` (nats-server installed, SHA-256 pinned)
- `nats`: matrix nats v2.14.10 + v2.15.3, `cargo test -p minga-bus` fail closed
- `nats-upgrade`: store upgrade proof
- daemon-backed: containerd + TLS registry, `MINGA_REQUIRE_CONTAINERD=1`
- netns: kernel overlay paths, `MINGA_REQUIRE_NETNS=1`

## Fixtures and Factories

**Test Data:** Built inline as struct literals (`ClusterNode { ... }`, `Tenant { ... }`), JSON via `serde_json::json!`. Compose fixtures inline in CLI tests.

**Location:** In each test file; shared setup in `tests/common/`.

## Coverage

**Requirements:** None enforced.

## Test Types

**Unit Tests:** Inline modules, pure logic (scheduler, budgets, parsing).

**Integration Tests:** `tests/` dirs against real NATS, redb, Raft clusters (`multi_node.rs`), HTTP API.

**E2E Tests:** `crates/minga-cli/tests/deploy_e2e.rs`, `state_e2e.rs` exercise the binary flows.

## Common Patterns

**Async Testing:**
```rust
async fn next_log(stream: &mut minga_bus::LogEventStream) -> LogEntry {
    tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("timed out waiting for log entry")
        .expect("log stream ended unexpectedly")
}
```
Always wrap waits in `tokio::time::timeout`.

**Skippable external test:**
```rust
let Some(bus) = connect().await else { return };
```

**Error Testing:** match the variant (`assert!(matches!(err, ApiError::NotFound(_)))`) and check HTTP status in API tests.

---

*Testing analysis: 2026-11-29*
