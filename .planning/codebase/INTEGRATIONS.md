# External Integrations

Mapped 2026-12-09 at HEAD `f4ba5bd33a92e7d564cbeec2b555cff385f277da`. Minga's
integrations are mostly local/embedded daemons and wire protocols rather than SaaS
APIs — it is built for air-gapped sites.

## APIs & External Services

- **Docker Engine API (subset, server side)** — Minga *implements* the Docker Engine
  REST API on the manager (default bind `0.0.0.0:2375`, `--api-bind`), so existing
  `docker` CLI / Compose tooling talks to it: routes in
  `crates/minga-api/src/server.rs` (`/_ping`, `/:version/version`, containers,
  services, tasks, …), handlers in `crates/minga-api/src/handlers.rs`, bearer-token
  auth via `MINGA_API_TOKEN` (`build_router_with_auth`). `minga deploy` writes
  translated Compose through this API (`crates/minga-cli/src/deploy.rs`).
- **Native gRPC API** — tonic/prost service alongside the REST API
  (`crates/minga-api`, `crates/minga-node` uses tonic for containerd).
- **containerd gRPC API (client)** — hand-written client over
  `/run/containerd/containerd.sock` (`crates/minga-node/src/containerd/client.rs`,
  `DEFAULT_SOCKET`); image pull, OCI spec build (`oci.rs`), task lifecycle
  (`runtime.rs`). `ctr` binary used to pull/preload images into the `minga`
  containerd namespace.
- **NATS server** — `async-nats 0.50` client in `crates/minga-bus`; manager spawns a
  private `nats-server` sidecar on `127.0.0.1` when `MINGA_NATS_URL` is unset
  (`crates/minga-cli/src/sidecar.rs`); multi-node deployments point all nodes at one
  external TLS NATS (`MINGA_NATS_URL=tls://…` + `MINGA_NATS_TLS_*`). CI pins
  `nats-server` `v2.15.3` (and tests `v2.14.10`) with SHA-256-verified downloads.
- **LLM egress proxy upstream** — `crates/minga-egress` proxies to a configurable
  upstream LLM API (default `https://api.openai.com`, `proxy.rs:46,99`), with
  AWS SigV4 signing support (`aws-sigv4`, e.g. for Bedrock-style endpoints),
  token/cost budgets, LRU caching, and secret redaction. Runs only on the node
  for agent-sandbox workloads.

### NATS/JetStream usage (detail)

- Subject namespace rooted at `minga.{tenant}.…`: node status/event/heartbeat,
  task status/event, log chunks (`minga-bus/src/subjects.rs`).
- JetStream: KV stores, streams with retention policies, pull consumers
  (`AckPolicy`, `DeliverPolicy`) and ordered push consumers
  (`crates/minga-bus/src/nats.rs`); tested against real `nats:2.15.3-alpine`
  containers via testcontainers (`crates/minga-bus/tests/`).
- Auth: NATS operator/account/tenant JWTs + nkeys (`nats-jwt-rs`, `nkeys`),
  per-tenant credentials issued by the API (`crates/minga-api/src/nats_credentials.rs`),
  TLS via rustls (`crates/minga-bus/src/tls.rs`).
- In-memory bus implementation for tests (`crates/minga-bus/src/memory.rs`).

## Data Storage

- **redb 2** — embedded single-file ACID KV store; backs openraft log/snapshot
  storage and the state-machine store (`crates/minga-state/src/store.rs`,
  `log_store.rs`). Persisted per node under its data directory.
- **openraft 0.9** — Raft consensus, sharded Raft groups for desired state and
  placement; Raft RPC over rustls TLS (`crates/minga-state/src/network.rs`,
  mandatory on non-loopback `MINGA_BIND`).
- **NATS JetStream** — durable event streams/KV for the bus (retention policies,
  consumer caps); in-memory bus for unit tests.
- **containerd content store** — OCI images and snapshots, external daemon.
- **Local files**: `minga-ctl` YAML config with named contexts
  (`crates/minga-ctl/src/config.rs`); registry `config.json` `auths` written 0600
  (`crates/minga-ctl/src/cmd/registry.rs`); node env file `/etc/minga/minga.env`;
  systemd unit `scripts/minga.service`; cluster state backup/restore via
  `minga-ctl`.

## Authentication & Identity

- **Docker Engine API**: bearer token (`MINGA_API_TOKEN`, required on non-loopback
  API bind) or mutual TLS client certs; token generated e.g. via
  `openssl rand -hex 32` (`scripts/minga.env.example`).
- **Raft RPC TLS**: X.509 node certificates issued by `minga tls init-ca` /
  `minga tls issue-node --role manager` (rcgen/x509-parser); required on any
  non-loopback `MINGA_BIND`.
- **NATS identity**: operator JWT + account JWTs + per-tenant nkey/JWT credentials
  (`MINGA_NATS_OPERATOR_JWT`, `MINGA_NATS_ACCOUNT_JWT_FILE`,
  `MINGA_NATS_TENANT_SIGNER_DIR`, `MINGA_NATS_SYS_CREDENTIALS_FILE`); NATS
  connections are certificate-only over TLS; sidecar JWT issuance in
  `crates/minga-cli/src/sidecar.rs`.
- **Registry auth**: `minga-ctl registry login/logout` manages Docker-style
  `auths` entries (base64 user:pass) for ghcr.io / quay.io / index.docker.io in a
  0600 config.json (`crates/minga-ctl/tests/registry.rs` verifies behavior).
- **Join tokens**: `MINGA_JOIN_TOKEN_KEY_FILE` for worker join (`minga join`).
- **WireGuard overlay keys**: x25519-dalek static keypairs for the node overlay
  (`crates/minga-net`, `minga-bus` TLS uses x25519-dalek too in net crate).

## Monitoring & Observability

- **Prometheus metrics** — `prometheus 0.13` crate; HTTP server in
  `crates/minga-telemetry/src/lib.rs` exposing `/metrics`, `/healthz`, `/readyz`
  on `MINGA_METRICS_BIND` (default `127.0.0.1:9100`); `minga-ctl metrics`/`health`/
  `doctor` consume them (`crates/minga-ctl/src/cmd/`).
- **Structured logging** — `tracing 0.1` + `tracing-subscriber 0.3`
  (`env-filter`, `fmt`, `json`) + `tracing-appender 0.2`; level via
  `MINGA_LOG_LEVEL`, JSON logs by default.
- **Log streaming** — worker task logs published as chunks on NATS subjects
  `minga.{tenant}.log.node.{node}.{task}` (`minga-bus/src/subjects.rs`),
  aggregated by the manager; `minga-ctl logs` reads them.
- **Health**: `/readyz` returns 503 until the node is ready (surfaced via
  `minga-ctl doctor` / `health`).

## CI/CD & Deployment

- **GitHub Actions** (`.github/workflows/`), all actions pinned to full commit SHAs,
  `permissions: contents: read`:
  - `ci.yml` — on push to `main` + PRs, `ubuntu-24.04`: release-archive check
    (`scripts/check-release-archive.sh`), SHA-256-pinned `nats-server` install
    (v2.15.3; NATS suite also v2.14.10), `cargo fmt --all --check`,
    `cargo clippy --all-targets -- -D warnings`, `cargo test --workspace`.
  - `release.yml` — on tags: builds `minga`/`minga-ctl`/`nats-server`/`ctr`
    binaries per arch into release tarballs + `SHA256SUMS`, pushes multi-arch
    (`linux/amd64`, `linux/arm64`) Docker image to `ghcr.io/${{ github.repository }}`
    via `docker/build-push-action` (semver/major.minor/latest/edge tags), publishes
    GitHub Releases (`softprops/action-gh-release`) with `install.sh`.
  - `pages.yml` — builds the Astro site in `site/` (Node 26) and deploys to
    GitHub Pages on `main` pushes touching `site/`, `docs/`, README/CHANGELOG.
- **Runtime image**: `Dockerfile` — `ubuntu:24.04` base + `ca-certificates`,
  `iproute2`, `iptables`, `procps`; copies `minga`, `minga-ctl`, `nats-server`,
  `ctr`, licenses; entrypoint `/usr/local/bin/minga`.
- **Install**: `install.sh` (release-archive installer; archive contents checked by
  `scripts/check-release-archive.sh`); `scripts/minga.service` systemd unit.
- **Tests use containers**: testcontainers pulls `nats:2.15.3-alpine`,
  `alpine:3.19`, `docker:25-cli` (`minga-bus/tests/common/mod.rs`,
  `minga-api/tests/integration.rs`, the latter also honors `DOCKER_HOST` /
  `/var/run/docker.sock`).

## Environment Configuration

- Node env file `/etc/minga/minga.env` (see `scripts/minga.env.example`): role,
  node id, Raft bind/peers/TLS, API token + bind (2375), external NATS URL/TLS
  material, metrics bind (9100), log level; manager-only vars listed explicitly
  (workers refuse to start with them set).
- `minga-ctl` context config: YAML with `contexts:` map (endpoint, `api_token`),
  `--context` flag (`crates/minga-ctl/src/config.rs`).
- CLI flags mirror env vars (`--peer`, `--label`, `--raft-tls-*`, `--api-bind`,
  `--metrics-bind` …) in `crates/minga-cli/src/main.rs`.
- Egress proxy config: upstream base URL per route, token/cost budgets
  (`crates/minga-egress/src/routes.rs`, `proxy.rs`).

## Webhooks & Callbacks

- None in the classic HTTP-webhook sense. The closest equivalents are NATS
  subscriptions: managers subscribe to node heartbeat/status and task event
  subjects (`minga.{tenant}.node.>.heartbeat`, `…task.>.event`, ordered push
  consumers in `crates/minga-bus/src/nats.rs`) and react by reconciling desired vs
  actual state (`crates/minga-scheduler/src/reconcile.rs`); workers subscribe to
  task assignments and publish status back. TLS alerting/webhook-style callbacks
  exist only in tests (`nats_tls.rs`).
