# Codebase Concerns — Minga

- Date: 2026-12-09
- HEAD: f4ba5bd33a92e7d564cbeec2b555cff385f277da
- Scope: all crates under `crates/`, `AGENTS.md` boundaries, `docs/adr/`, `docs/*.md`, `.planning/STATE.md`, `CHANGELOG.md`

## Tech Debt

- **Firecracker runtime is a compile-only stub.** `crates/minga-sandbox/src/firecracker.rs:61-72` has `// TODO: implement Firecracker microVM creation` and every method returns `"Firecracker runtime is a stub — not yet implemented"`. Only `WasmtimeRuntime` (`crates/minga-sandbox/src/wasmtime_rt.rs`) is real, so agent workloads have no VM-level isolation option despite `FirecrackerRuntime` being part of the `SandboxRuntime` trait surface.
- **Container log capture gap.** Per `docs/roadmap-v0.1.0.md:155`, `ContainerdRuntime::logs` historically returned an empty `Vec` with a TODO; the surrounding pipeline (supervisor streaming, bus history, `minga logs`) exists but real FIFO destinations, reader lifecycle, durable acknowledged replay, per-task authorization on history, and gap-free follow were listed as missing.
- **Service update ignores `rollback` and `version`.** `update_service` (`crates/minga-api/src/handlers.rs:416-465`) takes `Query(_query)` and never reads it, though `ServiceUpdateQuery` models both (`crates/minga-api/src/models.rs:777-784`). `Service.previous` is a transient auto-rollback target cleared on settle (`crates/minga-scheduler/src/reconcile.rs:32-33`), and `Version.Index` is always `1` (`crates/minga-api/src/translate.rs:524`) — noted as known context in `docs/adr/0005-api-identity-and-roles.md`.
- **Worker-side offline spool not built.** ADR 0002 (`docs/adr/0002-event-bus-nats.md:120`) explicitly lists `SpoolingBus` as "Not built", so workers have no offline spool; on a bus outage the scheduler's only protection is the lease grace heuristic in `crates/minga-scheduler/src/lib.rs:141-226` (skip reconciliation for `2 * NODE_RENEW_INTERVAL_SECS` when leases look incomplete).
- **Placeholder route entry.** `crates/minga-cli/src/main.rs:2824` contains `vec![format!("{}/32", "0.0.0.0")] // placeholder`.
- **Two `unreachable!("loop returns on success or final failure")` in retry loops** (`crates/minga-bus/src/nats.rs:544`, `:1466`) — correct today, but any refactor of the loop's exit paths turns them into panics in the manager.
- **High `unwrap()` density in non-test code**, e.g. `crates/minga-api/src/server.rs` (336 sites), `crates/minga-api/src/handlers.rs` (238), `crates/minga-node/src/supervisor.rs` (160), `crates/minga-node/src/registration.rs` (105), `crates/minga-egress/src/proxy.rs` (85), `crates/minga-net/src/dns_server.rs` (79), `crates/minga-sandbox/src/wasmtime_rt.rs` (69), `crates/minga-cli/src/main.rs` (61). Many are in `#[cfg(test)]` modules, but the src counts include production paths.

## Known Bugs / Historical Fragility (fixed, but patterns to watch)

Recorded in `CHANGELOG.md` and `.planning/STATE.md`; listed because they show fragile spots:

- containerd UNKNOWN state read as clean exit (fixed #238) — supervisor now requires 5 consecutive UNKNOWN reads.
- Manager restart while last-seen leader is down exited instead of retrying (fixed #341).
- Pre-label objects are invisible to label filters and leak past `docker stack rm`, still counting against quotas (#334, not reproduced).
- containerd call with no deadline could hang the supervisor forever (fixed #275: 30 s call / 5 min pull deadlines; a stuck call still delays its pass).
- Raft `snapshot not found` when a manager fell >~1,000 entries behind (fixed #234); adding a manager could add a voter before any replication (fixed #241).
- 1.2.0 `MINGA_COMMANDS`/`MINGA_LOGS` subject overlap with tenant-first `MINGA_EVENTS` broke stream migration (fixed #204).
- Refused tenant delete left the tenant stuck "being deleted", blocking manager restarts (#291).
- `.planning/STATE.md` records a **release gate**: NATS 2.15 caps streams at 1,000 consumers by default, which breaks assignment watches around ~500 workers; the fix (explicit `max_consumers = 100,000` in `setup_kv`) missed PR #87's squash merge and must land via PR #89 before any `v*` tag on 2.15.3.

## Security Considerations

- **API auth model is thin.** Per `docs/adr/0005-api-identity-and-roles.md` (status: partially implemented): one shared bearer token, Basic-auth password also accepted, no roles, no audit trail, and with no token configured every request passes. Default bind is `0.0.0.0:2375` (`crates/minga-cli/src/main.rs:505,1666,1955,2204`); `docs/cli.md:185` notes the manager now refuses a non-loopback bind without `--api-token` or client TLS, but `--api-token` over plain HTTP sends the token in cleartext.
- **Raft mTLS does not verify peer identity** — any CA-signed certificate can open a Raft connection (`crates/minga-state/src/network.rs:107` builds a verifier that checks the CA but not the peer name). Client side pins `MINGA_NODE_NAME`.
- **TLS key material written with umask permissions.** `minga tls` writes CA and node key files with plain `std::fs::write` (mode from umask, not 0600), and node certs use rcgen's default validity (year 4096) with no role claim (`docs/adr/0005`, `crates/minga-cli/src/main.rs:660-788`). `crates/minga-node/src/secrets.rs:52,320` does enforce 0600-style checks for secrets, showing the correct pattern exists elsewhere.
- **Fail-closed secret check exists but is a narrow gate**: `crates/minga-node/src/containerd/runtime.rs:715` — a missing/unsafe secret fails closed; good.
- **`unsafe` syscall surface** (all need `// SAFETY:` justification per `AGENTS.md`): `libc::mkfifo`/`fcntl`/`read` on log FIFOs in `crates/minga-node/src/containerd/runtime.rs:249,322,348`; `flock` in `crates/minga-ctl/src/config.rs:235`; `kill` in `crates/minga-ctl/src/transport.rs:305`; `geteuid`/`sysconf` in `crates/minga-node/src/registration.rs:84-86` and `secrets.rs:320`. All are raw libc calls around filesystem/process operations — the highest-risk code in the repo.
- **Agent budget enforcement is node-local and admission-time only** (`docs/agent-plane-roadmap.md:49`, `docs/agent-usage.md:54`): an uncapped upstream response can exceed the remaining budget; no cluster-wide per-customer spend limit (B6) or request-rate limit (B7) yet. Egress proxy LRU cache and redaction live in `crates/minga-egress/src/proxy.rs`.
- **State export exposes every tenant's service specs (env included) to any admin-role operator cert or the API token** (`CHANGELOG.md:16`, `docs/backup.md`).

## Performance Bottlenecks

- **No per-call deadline historically**; now 30 s per containerd call, 5 min per image transfer (`CHANGELOG.md:18`), but a stuck call still delays the whole supervisor pass on that node.
- **Scheduler lease grace is a heuristic**: after any lease-read failure it skips reconciliation for two renew intervals (`crates/minga-scheduler/src/lib.rs:141-226`), so placement stalls cluster-wide during bus instability rather than degrading partially.
- **Leader reads the whole Raft state once at startup to build a snapshot** (`CHANGELOG.md:20`) — O(state) startup cost on every manager boot.
- **Per-packet data path is Rust-only by ADR 0001**, but the egress proxy (`crates/minga-egress/src/proxy.rs`, 85 unwraps) sits inline on agent LLM traffic with LRU caching; upstream reads are not cancelled on client disconnect (`docs/agent-usage.md:54`), so a stalled client still consumes upstream/provider budget.
- Benchmark caveats in `docs/benchmark.md:170-197`: matched-workload gap vs Swarm unmeasured; single-node-only results for v1.0.1.

## Fragile Areas

- **Wire format has no schema revision** (`docs/architecture.md:40`): all nodes in a cluster must run the same build; unknown fields are silently dropped by relayers. "Upgrade every node together."
- **Persisted format version is a single byte (currently 10)** (`crates/minga-state/src/codec.rs`); migrations are manual, guarded only by frozen fixtures in `crates/minga-state/tests/fixtures/`.
- **iptables backend switching leaves rules in both nft and legacy backends** (`docs/networking.md:134`); leftover chains (including other firewalls' DROP policies) still apply until a reboot/manual purge.
- **Bus cleanup is partially non-atomic**: tenant delete can return 503 after the tenant is already gone (`CHANGELOG.md:169`).
- **Error-swallowing patterns**: `let _ = ...send(...)` on all bus channels in `crates/minga-bus/src/memory.rs` (events/kv/logs/lease at lines 264, 533, 542, 569, 630, 758, 1016, 1043) — on the memory bus a full channel silently drops events; `nats.rs:2821` ignores consumer-delete errors; `crates/minga-cli/src/main.rs:2924,2931` ignores runtime destroy errors.
- **Lease-based liveness can misjudge nodes during bus outages** (see Performance Bottlenecks) — a wrong "all dead" decision would mass-remove tasks; mitigated only by the grace window.

## Scaling Limits

- **~500 workers per cluster on NATS 2.15.3** due to the default 1,000-consumer-per-stream cap on `KV_MINGA_ASSIGN` (`.planning/STATE.md`, Phase 14); fix pending in PR #89 (explicit 100,000).
- **Network supernet yields 256 distinct /24s**, then exhausts with a clear failure (`crates/minga-scheduler/src/netassign.rs:348` test) — a hard ceiling on Compose networks per cluster with the default supernet.
- **pids limit fixed at 4096 per container**, not configurable per service (`deploy.resources.limits.pids` is refused); a memory limit does not limit swap (`docs/troubleshooting.md`).
- **Target scale** is ~5,000 nodes (`docs/adr/0001`), but multi-VM cross-node proof was only done on single hosts (OrbStack); real multi-machine WireGuard relay requirements are documented but thinly tested (`.planning/STATE.md` Phase 13-07).
- Raft log purge beyond ~5,000 entries previously broke lagging managers (#234) — verify headroom at scale.

## Dependencies at Risk

- **`nats-server` Go sidecar** (pinned v2.15.3 with SHA256 pins, `.planning/STATE.md`): external binary, upgrade path 2.10→2.15 proven only via `scripts/nats-upgrade-proof.sh`; 2.14.10 CI matrix and pre-2.12.5 servers refuse the consumer-cap update (logged only). External NATS clusters are outside the data directory/backup (`docs/backup.md:116`).
- **openraft 0.9** (`Cargo.toml`): membership/snapshot behavior quirks drove fixes #234/#241; upgrading openraft is a control-plane-wide event.
- **wasmtime 50** (default-features off, cranelift): large compile footprint; agent sandbox execution depends entirely on it since Firecracker is a stub.
- **redb 2** for Raft log + state: single-byte format version limits migrations; data from ≤1.0.2 is unreadable without deleting `raft_log.redb`/`state.redb`.
- **rcgen 0.13** issues node certs valid until year 4096 with no role — long-lived credentials by default.
- **reqwest 0.12 / axum 0.7 / tokio 1** — mainstream, but `async-nats 0.50` ties bus behavior to server 2.10–2.15 compat features.

## Missing Critical Features

- Firecracker microVM sandbox backend (`crates/minga-sandbox/src/firecracker.rs`) — stub only.
- Worker offline spool (`SpoolingBus`, ADR 0002) — air-gapped/flaky-link workers lose bus connectivity with no local queue.
- Clustered/HA NATS: managers' sidecars have no client TLS or route flags; HA requires running NATS outside Minga (`docs/adr/0002-event-bus-nats.md:120`).
- Cluster-wide agent budgets (B6) and rate limits (B7) (`docs/agent-plane-roadmap.md:49`); no audit of agent calls; AI excluded from offline appliances (§E).
- Per-service pids/memory tuning; `internal: true` networks are refused (breaking, #270) and pre-existing internal networks are not isolated.
- Log history per-task authorization and gap-free follow (`docs/roadmap-v0.1.0.md:191`).
- Compliance certifications (FIPS/SOC 2) unassessed (`docs/roadmap-v0.1.0.md:211`).
- Docker API service update `rollback`/`version` query params parsed but ignored (`crates/minga-api/src/handlers.rs:416-465`).

## Test Coverage Gaps

- Workspace test suite: 932 tests across 58 binaries (`.planning/STATE.md`), but distribution is uneven:
  - `minga-egress` — 98 unit tests, **0 integration test files** (`crates/minga-egress/tests/` missing); the proxy enforcing token budgets is only unit-tested.
  - `minga-sandbox` — 51 unit tests, **0 integration files**; the Firecracker stub has only "returns stub error" tests.
  - `minga-telemetry` — 10 unit tests, **0 integration files** (health/metrics endpoints untested at HTTP level).
  - `minga-compose` — only 2 integration files, 26 unit tests; Compose is the untrusted-input parser, a prime fuzz target with none present.
- `#[ignore]`d tests requiring real binaries/Docker: `crates/minga-bus/tests/nats_upgrade.rs`, `nats_cluster` (Docker-only, no host Docker per STATE.md); node netns tests skip when not root (`crates/minga-node/tests/netns.rs:90`).
- No fuzz targets anywhere in the workspace (no `cargo-fuzz` / `fuzz/` dir).
- Heavy `unwrap()` in `crates/minga-api/src/server.rs` and `handlers.rs` means many panic paths are test-only exercised.
