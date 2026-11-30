# Codebase Concerns

**Analysis Date:** 2026-11-29

Sources: open GitHub issues (`gh issue list`), `CHANGELOG.md` [Unreleased] and 1.3.0-rc.2 entries, and code scans of `crates/`. Issue numbers are given so planners can check owner labels (`owner:omp` / `owner:claude-code`) before taking work.

## Tech Debt

**Oversized modules:**
- Issue: Several files are over 2,500 lines and mix many responsibilities.
- Files: `crates/minga-api/src/handlers.rs` (4589), `crates/minga-api/src/server.rs` (4172), `crates/minga-cli/src/main.rs` (4105), `crates/minga-bus/src/nats.rs` (3030), `crates/minga-node/src/supervisor.rs` (2965), `crates/minga-api/src/translate.rs` (2888), `crates/minga-egress/src/proxy.rs` (2880), `crates/minga-state/src/state_machine.rs` (2701), `crates/minga-node/src/netns.rs` (2455), `crates/minga-node/src/containerd/runtime.rs` (2294)
- Impact: Merge conflicts across parallel lanes; hard reviews; PRs easily exceed the 400-line auto-merge limit.
- Fix approach: Split by resource/route group (e.g. `handlers/` submodules per Docker API resource; CLI subcommands into modules). Use `rust-refactor-helper`.

**Firecracker sandbox is a stub:**
- Issue: `// TODO: implement Firecracker microVM creation.`
- Files: `crates/minga-sandbox/src/firecracker.rs:61`
- Impact: Only non-microVM sandbox isolation is real.
- Fix approach: Implement or gate the backend so it cannot be selected.

**Compose keys accepted then ignored (violates "unknown keys fail loudly"):**
- Issue: Modelled keys parsed but not applied: `stop_grace_period`, `stop_signal` (#256), more keys (#273); services without `restart_policy` never restart (#235).
- Files: `crates/minga-compose/src/`, `crates/minga-api/src/translate.rs`
- Fix approach: Either implement each key end to end or reject it at load, as done for `internal: true` (#270).

**Unwrap/expect density in non-test code:**
- Files: `crates/minga-api/src/server.rs` (~289), `crates/minga-bus/src/memory.rs` (~222), `crates/minga-api/src/handlers.rs` (~181), `crates/minga-node/src/registration.rs` (~111), `crates/minga-node/src/supervisor.rs` (~110), `crates/minga-state/src/state_machine.rs` (~95) (counts include inline `#[cfg(test)]` modules)
- Impact: Possible panics in long-running manager/node processes.
- Fix approach: Audit non-test occurrences; use `m06-error-handling` patterns.

**Wire/state format churn:**
- Issue: Format went v11 to v12 to v13 within one release cycle; every bump requires all nodes upgraded together and is one-way.
- Files: `crates/minga-state/src/state_machine.rs`, `crates/minga-state/tests/format.rs`, `docs/adr/0009-raft-apply-rule-versions.md`
- Impact: Rollback to 1.2.0 breaks (#237, #236); #243 changed an apply refusal without a level gate; #242 manager added after 1.2.0 upgrade diverges.
- Fix approach: Gate every apply-rule change behind a version level per ADR 0009.

## Known Bugs

**Node supervisor hangs and restart semantics:**
- Symptoms: containerd calls have no timeout and hang the supervisor (#275); log shipping waits on JetStream before restarts run (#276); failed start retried every 2 s with no backoff (#269); restart window dropped and attempts never reset (#257).
- Files: `crates/minga-node/src/supervisor.rs`, `crates/minga-node/src/containerd/runtime.rs`
- Trigger: Slow/stuck containerd, NATS outage, crash-looping task.

**Container status misreporting:**
- Symptoms: task missing from containerd reported Running (#239); containerd UNKNOWN status read as clean exit (#238).
- Files: `crates/minga-node/src/containerd/runtime.rs`, `crates/minga-node/src/supervisor.rs`

**Task networking robustness:**
- Symptoms: one bad namespace blocks all task networking at start (#260); failed setup leaves rules, netns and secrets behind (#258); WireGuard peer failing once is never retried (#259); bridge firewall rules lost after firewall reload (#247); one failed DNS bind takes node DNS down for every network (#244); node DNS answers one UDP query at a time (#262).
- Files: `crates/minga-node/src/netns.rs`, `crates/minga-net/src/`, `crates/minga-node/src/secrets.rs`

**State / API:**
- Symptoms: state export refused once a second tenant exists (#251, high); import drops default tenant quotas and NATS revocations (#255); removed default-tenant node can re-register (#280); tenants from v12 lack generation fencing (#252).
- Files: `crates/minga-state/src/`, `crates/minga-api/src/handlers.rs`, `crates/minga-node/src/registration.rs`, `crates/minga-bus/src/nats.rs`

**Observability:**
- Symptoms: `replication_lag` never set, Raft metrics missing (#246); metrics-port `/readyz` reports ready without quorum (#245).
- Files: `crates/minga-telemetry/src/`, `crates/minga-cli/src/main.rs`

## Security Considerations

**Host bind mounts:**
- Risk: Tenant services can bind-mount any host path (#240) — tenant escape to host.
- Files: `crates/minga-api/src/translate.rs`, `crates/minga-node/src/containerd/runtime.rs`
- Recommendations: Allowlist per tenant; default deny.

**No seccomp profile:**
- Risk: Containers run without seccomp (#272). Process limit of 4096 now set (#271) but not configurable.
- Files: `crates/minga-node/src/containerd/runtime.rs`

**Node role from its own lease:**
- Risk: A node's role is self-asserted (#253).
- Files: `crates/minga-node/src/registration.rs`

**Cross-tenant information leak:**
- Risk: Subnet overlap error reveals other tenants' networks (#254); breaks ADR 0008 "cross-tenant reference returns 404".
- Files: `crates/minga-api/src/handlers.rs`

**Egress SSRF denylist gaps:**
- Risk: Several reserved ranges missing (#263).
- Files: `crates/minga-egress/src/proxy.rs`

**Supply chain / release:**
- Risk: No cargo-deny gate; protobuf 2.28.0 advisory (#250); releases unsigned, no SBOM/provenance (#248); releases not gated on CI, main unprotected (#249); no SECURITY.md (#267).
- Files: `.github/workflows/`, `Cargo.toml`, `install.sh`

**Unsafe code:**
- Files with `unsafe {`: `crates/minga-cli/src/main.rs`, `crates/minga-ctl/src/config.rs`, `crates/minga-ctl/src/transport.rs`, `crates/minga-node/src/registration.rs`, `crates/minga-node/src/secrets.rs`, `crates/minga-node/src/containerd/runtime.rs`
- Recommendations: Each block needs a `// SAFETY:` comment; run `unsafe-checker` on changes.

## Performance Bottlenecks

**Node DNS serial UDP handling:**
- Problem: One query at a time (#262).
- Files: `crates/minga-net/src/`
- Improvement path: Spawn per-query or use a bounded worker pool.

**Manager startup snapshot build:**
- Problem: Each manager start reads its whole state once to build a snapshot (CHANGELOG, #234).
- Files: `crates/minga-state/src/`
- Improvement path: Build lazily on first snapshot request.

## Fragile Areas

**Raft membership and log purge:**
- Files: `crates/minga-state/src/`, `crates/minga-api/src/server.rs` (`POST /minga/managers`)
- Why fragile: Recent fixes (#234 snapshot after purge, #241 catch-up before voter) show openraft defaults are unsafe for this project; membership changes can stop writes.
- Safe modification: Test with log purge and lagging learners; keep the 60 s catch-up wait.
- Test coverage: Cluster tests in `crates/minga-state/tests/`.

**NATS stream layout and migrations:**
- Files: `crates/minga-bus/src/nats.rs`
- Why fragile: Overlapping subjects broke upgrade from 1.2.0 stores (rc.2, #204; see the `MINGA_EVENTS` entry in `CHANGELOG.md`); tenant generation fencing (#203, #252).
- Safe modification: Every subject carries the tenant (ADR 0008); test migration from 1.2.0 stores.
- Test coverage: `crates/minga-bus/tests/nats_tls.rs`; flaky cluster test reading KV before leader (#284). Local port 4222 is used by another project; run tests on their own nats-server/port.

**Host firewall integration:**
- Files: `crates/minga-node/src/netns.rs`
- Why fragile: iptables-nft vs legacy differences (#204), rule loss on reload (#247), rollback leaves DROP rules (#237).

## Scaling Limits

**JetStream store per tenant:**
- Current capacity: Store fills at about seven tenants (#261).
- Files: `crates/minga-bus/src/nats.rs`
- Scaling path: Per-tenant stream limits sized from quota; configurable store size.

**Disk on nodes:**
- Limit: Unused images never reclaimed (#274).
- Files: `crates/minga-node/src/containerd/runtime.rs`

## Dependencies at Risk

**protobuf 2.28.0:**
- Risk: Known advisory (#250).
- Migration plan: Upgrade or replace; add `cargo deny check` to CI.

**openraft:**
- Risk: Default catch-up/snapshot behaviour caused #234 and #241.
- Migration plan: Pin version; cover with membership tests before upgrades.

## Missing Critical Features

**Operations runbooks and alerting:**
- Problem: No alert rules or runbook for quorum/NATS loss (#264); stale docs (#266); install.sh wrong unit path, no offline mode (#265) — blocks air-gapped installs.

**Release gating:**
- Problem: 1.3.0 gates not yet run on rc.3 (#268).

## Test Coverage Gaps

**Failure injection on the node:**
- What's not tested: containerd timeouts, partial netns setup cleanup, firewall reload.
- Files: `crates/minga-node/src/supervisor.rs`, `crates/minga-node/src/netns.rs`
- Risk: Hangs and leaked host resources in production.
- Priority: High

**Multi-tenant export/import round trip:**
- What's not tested: export with more than one tenant, import preserving quotas/revocations (#251, #255).
- Files: `crates/minga-state/tests/`, `crates/minga-api/src/handlers.rs`
- Priority: High

**Upgrade/rollback paths:**
- What's not tested: 1.2.0 to 1.3.0 mixed clusters and rollback (#237, #242).
- Files: `crates/minga-state/tests/format.rs`
- Priority: Medium

---

*Concerns audit: 2026-11-29*
