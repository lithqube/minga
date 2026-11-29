# External Integrations

**Analysis Date:** 2026-11-29

## APIs & External Services

**Event bus - NATS / JetStream:**
- Heartbeats, task status, agent run steps, KV (`docs/adr/0002-event-bus-nats.md`)
  - SDK/Client: `async-nats` 0.50 in `crates/minga-bus/src/nats.rs`; subjects in `crates/minga-bus/src/subjects.rs` (tenant in every subject); in-memory impl `crates/minga-bus/src/memory.rs`; TLS `crates/minga-bus/src/tls.rs`
  - Server: bundled `nats-server` run as sidecar process by the manager (`crates/minga-cli/src/sidecar.rs`), looked up next to the `minga` binary or via `MINGA_NATS_SERVER_BIN`
  - Auth: `MINGA_NATS_TOKEN`, or operator/account JWT mode (`MINGA_NATS_OPERATOR_JWT`, `MINGA_NATS_ACCOUNT_*`, `MINGA_NATS_TENANT_SIGNER_DIR`, `MINGA_NATS_SYS_CREDENTIALS_FILE`); per-tenant creds minted with `nats-jwt-rs` + `nkeys` (`crates/minga-api/src/nats_credentials.rs`); TLS via `MINGA_NATS_TLS_*`
  - CI tests multiple nats-server versions and a 2.10.22 upgrade (`scripts/nats-upgrade-proof.sh`)

**Consensus - Raft (openraft):**
- Desired state and placement only (`crates/minga-state`); workers are not Raft members (`docs/adr/0006-workers-leave-raft.md`); apply-rule versioning `crates/minga-state/src/apply_rules.rs` (`docs/adr/0009-raft-apply-rule-versions.md`)
  - Transport: TLS (rustls), manager certificates only; join tokens HMAC-signed (`crates/minga-state/src/join_token.rs`, `MINGA_JOIN_TOKEN_KEY_FILE`)

**Container runtime - containerd:**
- gRPC over unix socket, hand-written prost messages (`crates/minga-node/src/containerd/proto.rs`, `client.rs`, `image.rs`, `oci.rs`, `runtime.rs`); namespace `minga`
  - Socket: `--containerd-socket` CLI flag (`crates/minga-cli/src/main.rs`); `scripts/minga.service` passes `/run/containerd/containerd.sock`
  - Registry pulls with credentials (`crates/minga-node/src/containerd/credentials.rs`); `ctr` CLI used for image preload (`Dockerfile`, `talos/preload-images.yaml`)

**Docker-compatible API (inbound):**
- Docker Engine API subset `/:version/{services,tasks,networks,secrets,configs,nodes,info,version,audit,agent/*}` and `/_ping` (`crates/minga-api/src/server.rs`, `handlers.rs`, `translate.rs`); default bind `0.0.0.0:2375`
  - Auth: bearer `MINGA_API_TOKEN` or client-certificate mTLS with roles (`crates/minga-api/src/auth.rs`, `docs/adr/0005-api-identity-and-roles.md`)
- Compose files parsed strictly, unknown keys fail (`crates/minga-compose/src/keys.rs`)

**MCP server (stdio):**
- Tenant-scoped typed reads and agent change proposals over the API (`crates/minga-cli/src/mcp.rs`)

**Egress proxy (outbound for agent workloads):**
- Per-workload routes with injected credentials: Bearer, API key, AWS SigV4 (`crates/minga-egress/src/routes.rs`, `proxy.rs`); budgets `budget.rs`, response cache `cache.rs`, secret redaction `redact.rs`
  - Client: `reqwest`. The default upstream honors `HTTP_PROXY`/`HTTPS_PROXY`/`ALL_PROXY`; configured tenant routes use `route_client` (`proxy.rs`), which sets `.no_proxy()`, so they connect directly and ignore those variables
  - Credentials come from node-local tenant secret store (`crates/minga-node/src/secrets.rs`)

**Sandboxes:**
- wasmtime 50 (`crates/minga-sandbox/src/wasmtime_rt.rs`), warm pool `pool.rs`
- Firecracker (`crates/minga-sandbox/src/firecracker.rs`) - stub, returns error at runtime

**Networking - WireGuard + kernel:**
- Overlay mesh (`docs/adr/0007-wireguard-mesh.md`): keys via `x25519-dalek` (`crates/minga-net/src/wireguard.rs`), kernel interface setup and peer sync from bus KV (`crates/minga-node/src/wireguard.rs`) via `wg` and `ip` commands
- Netns, veth, bridges, DNAT via `ip`, `iptables`, `iptables-restore`, `nft` (`crates/minga-node/src/netns.rs`, `netns_rules.rs`)
- Embedded DNS (`crates/minga-net/src/dns_server.rs`), IPAM (`crates/minga-net/src/ipam.rs`), supernet `MINGA_OVERLAY_SUPERNET`

**SSH:**
- `minga-ctl` can reach a cluster through `ssh` (`crates/minga-ctl/src/transport.rs`); `DOCKER_HOST` read for compatibility

## Data Storage

**Databases:**
- redb 2 embedded - Raft log and state machine (`crates/minga-state/src/log_store.rs`, `store.rs`)
  - Connection: local data dir (CLI flags)
- NATS JetStream KV/streams - ephemeral/operational state

**File Storage:**
- Local filesystem only (WireGuard keys, TLS material, secrets, NATS resolver dir)

**Caching:**
- In-process `lru` (egress cache, sandbox pool)

## Authentication & Identity

**Auth Provider:**
- Custom: internal CA via `rcgen` (`minga tls init-ca`, `minga tls issue-node`, in `crates/minga-cli`), mTLS client identities with tenant + role, bearer API token, HMAC join tokens, NATS operator/account JWTs
- Multi-tenancy rules: `docs/adr/0008-multi-tenancy.md`

## Monitoring & Observability

**Error Tracking:**
- None

**Logs:**
- `tracing` + `tracing-subscriber` (fmt/json, env-filter) and `tracing-appender` (`crates/minga-telemetry/src/logging.rs`)
- Prometheus metrics and health endpoints on `MINGA_METRICS_BIND` (`crates/minga-telemetry/src/metrics.rs`, `health.rs`, `serve.rs`); `docs/adr/0004-observability.md`

## CI/CD & Deployment

**Hosting:**
- Self-hosted Linux nodes: systemd (`scripts/minga.service`), `install.sh`, container image (`Dockerfile`), Talos (`talos/`, `scripts/setup-talos-minga.sh`)
- Site: GitHub Pages (`.github/workflows/pages.yml`)

**CI Pipeline:**
- GitHub Actions: `.github/workflows/ci.yml` (fmt, clippy, workspace tests, NATS suites, NATS upgrade, containerd daemon tests with private TLS registry, overlay network on real kernel), `release.yml` (linux x86_64/aarch64 archives with SHA256-verified nats-server and ctr, multi-arch image, publish), `pages.yml`
- Actions pinned by commit SHA

## Environment Configuration

**Required env vars:**
- `MINGA_ROLE`, `MINGA_NODE_ID`, `MINGA_BIND` (manager), `MINGA_API_TOKEN` or API mTLS (non-loopback manager), `MINGA_NATS_URL` / NATS auth vars, `MINGA_NODE_JOIN_TOKEN_FILE` (worker)
- Test-only: `MINGA_TEST_NATS_URL`, `MINGA_REQUIRE_NATS`, `MINGA_REQUIRE_CONTAINERD`, `MINGA_TEST_REGISTRY_IMAGE/USER/PASSWORD`

**Secrets location:**
- `/etc/minga/minga.env` and referenced key/cert/JWT files on host; Raft holds tenant secret metadata only; secret values live only on the tenant's own nodes (`crates/minga-node/src/secrets.rs`, ADR 0008), and the API refuses inline values; GitHub Actions secrets for release

## Webhooks & Callbacks

**Incoming:**
- None (Docker API and MCP only)

**Outgoing:**
- None; agent egress goes only to configured routes via `crates/minga-egress`

---

*Integration audit: 2026-11-29*
