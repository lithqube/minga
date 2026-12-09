# Technology Stack

Minga is a Rust workspace (`resolver = "2"`, `members = ["crates/*"]`) that builds a
single `minga` binary (plus the `minga-ctl` operator CLI) replacing Docker Swarm for
edge/on-prem/air-gapped sites. Mapped 2026-12-09 at HEAD `f4ba5bd33a92e7d564cbeec2b555cff385f277da`.

## Languages

| Role | Language | Version / Edition | Source |
|---|---|---|---|
| Primary | Rust | stable channel, MSRV `rust-version = "1.97"`, edition 2021 | `Cargo.toml` (`[workspace.package]`), `rust-toolchain.toml` |
| Secondary | TypeScript / JavaScript (ESM) | Node 26, TypeScript ^5.9 | `site/package.json` (Astro marketing site only) |
| Secondary | Shell | bash | `install.sh`, `scripts/check-release-archive.sh`, `scripts/minga.service` |

`rust-toolchain.toml` pins `channel = "stable"` with `rustfmt` + `clippy` components.

## Runtime

- **Tokio 1** (`features = ["full"]`) — the sole async runtime across all crates.
- **containerd** (external daemon) — task lifecycle via a hand-written gRPC client over
  the unix socket `/run/containerd/containerd.sock`
  (`crates/minga-node/src/containerd/client.rs:69` `DEFAULT_SOCKET`); `ctr` binary is
  shipped alongside for image pull/preload into the `minga` containerd namespace.
- **nats-server** (external sidecar binary) — spawned by the manager when no external
  `MINGA_NATS_URL` is set (`crates/minga-cli/src/sidecar.rs`); pinned `v2.15.3` in CI.
- **wasmtime 50** — WebAssembly runtime for agent sandboxes (`crates/minga-sandbox`).
- Linux-only host tooling shelled out to by the node supervisor: `ip`, `iptables`,
  `sysctl` (netns, bridges, veth pairs, published-port DNAT) — see `Dockerfile`.

## Package Manager

- **cargo** (workspace at repo root, `Cargo.lock` committed). No `.cargo/config.toml`
  exists; profiles defined inline in root `Cargo.toml` (`[profile.dev]` uses
  `debug = "line-tables-only"`, `split-debuginfo = "off"`).
- Dependencies centralized in `[workspace.dependencies]` in `Cargo.toml`; each crate
  opts in with `dep.workspace = true`.

## Frameworks

| Layer | Framework | Where |
|---|---|---|
| Core HTTP API | **axum 0.7** + **tower 0.5** | Docker Engine API subset server in `crates/minga-api/src/server.rs`; egress proxy in `crates/minga-egress`; metrics server in `crates/minga-telemetry` |
| Core gRPC | **tonic 0.12** + **prost 0.13** | native gRPC API and containerd client in `crates/minga-node` |
| Core async | **tokio 1**, **futures 0.3** | everywhere |
| Core serialization | **serde 1** (+ `serde_json`, `serde_yaml 0.9`, `bincode 2`, `serde_path_to_error`) | Compose parsing in `crates/minga-compose`, state in `crates/minga-state` |
| Core CLI | **clap 4** (derive) | `crates/minga-cli/src/main.rs`, `crates/minga-ctl` |
| Core consensus/storage | **openraft 0.9** + **redb 2** | `crates/minga-state` (sharded Raft groups) |
| Core messaging | **async-nats 0.50** (NATS/JetStream client) | `crates/minga-bus` |
| Core TLS/crypto | **rustls 0.23** (ring), `tokio-rustls`, `rcgen`, `x509-parser`, `nkeys`, `nats-jwt-rs`, `x25519-dalek`, `sha2`, `hmac`, `aws-sigv4` | `crates/minga-api`, `crates/minga-state`, `crates/minga-net`, `crates/minga-egress` |
| Testing | **testcontainers 0.23** (spins up `nats:2.15.3-alpine`, `alpine:3.19`, `docker:25-cli` containers), `tokio` test-util, `tempfile 3` | `crates/minga-bus/tests/common/mod.rs`, `crates/minga-api/tests/integration.rs` |
| Build/CI | GitHub Actions (SHA-pinned actions), `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --workspace`; docker build-push to ghcr.io | `.github/workflows/ci.yml`, `release.yml`, `pages.yml` |
| Site | **Astro ^7** + rehype-mermaid + Playwright, deployed to GitHub Pages | `site/`, `.github/workflows/pages.yml` |

## Key Dependencies (critical crates from `[workspace.dependencies]`)

1. `tokio = "1"` (`full`) — async runtime, the backbone of every crate.
2. `async-nats = "0.50"` — NATS/JetStream client; the cluster event bus (`minga-bus`).
3. `openraft = "0.9"` — Raft consensus for replicated cluster state (`minga-state`).
4. `redb = "2"` — embedded ACID KV store backing Raft logs and state machine snapshots.
5. `axum = "0.7"` — HTTP servers (Docker Engine API, egress proxy, telemetry).
6. `tonic = "0.12"` / `prost = "0.13"` — gRPC: native API and containerd protocol (`minga-node`).
7. `clap = "4"` (derive) — CLI parsing for `minga` and `minga-ctl`.
8. `serde` / `serde_yaml = "0.9"` — Compose Specification parsing (`minga-compose`).
9. `rustls = "0.23"` (ring) — TLS everywhere (Raft RPC, NATS, API); no OpenSSL.
10. `wasmtime = "50"` — WASM sandbox runtime for agent workloads (`minga-sandbox`).

Also notable: `reqwest 0.12` (rustls-tls, no default TLS backend), `tracing 0.1` +
`tracing-subscriber 0.3` (env-filter, JSON), `prometheus 0.13`, `testcontainers 0.23`
(dev), `aws-sigv4` (SigV4 signing for the LLM egress proxy), `nkeys`/`nats-jwt-rs`
(NATS nkey/JWT credentials).

## Configuration

- **Workspace/build**: root `Cargo.toml` (`[workspace]`, `[workspace.dependencies]`,
  `[profile.dev]`), `rust-toolchain.toml` (stable + rustfmt/clippy). No
  `.cargo/config.toml`.
- **Runtime node config**: `/etc/minga/minga.env` read by `scripts/minga.service`
  (systemd unit); example at `scripts/minga.env.example` — `MINGA_ROLE`
  (manager|worker), `MINGA_NODE_ID`, `MINGA_BIND` (Raft RPC, e.g. `10.0.0.1:7001`),
  `MINGA_EXTRA_ARGS` (`--peer id=addr`, labels, Raft TLS paths), `MINGA_API_TOKEN`
  (Docker Engine API bearer, port 2375), `MINGA_NATS_URL` + `MINGA_NATS_TLS_*`
  (external NATS), `MINGA_METRICS_BIND` (`127.0.0.1:9100`), `MINGA_LOG_LEVEL`.
- **CLI config**: `minga-ctl` YAML config with named `contexts` (endpoint +
  `api_token`) — `crates/minga-ctl/src/config.rs`.
- **Registry credentials**: Docker-style `config.json` `auths` map written 0600 by
  `minga-ctl registry login` (ghcr.io, quay.io, index.docker.io) —
  `crates/minga-ctl/src/cmd/registry.rs`.
- **Compose input**: Docker Compose Specification YAML (full spec + `x-` extensions)
  parsed by `crates/minga-compose`.
- **CI env**: `CARGO_TERM_COLOR=always`; NATS server version pinned with SHA-256 in
  `.github/workflows/ci.yml`.

## Platform Requirements

- **OS**: Linux only (netns/veth/iptables/iproute2, unix sockets, `libc`). CI runs on
  `ubuntu-24.04`; runtime container base is `ubuntu:24.04` (`Dockerfile`).
- **Architectures**: `linux/amd64` and `linux/arm64` (release workflow builds both;
  `Dockerfile` is multi-arch via `TARGETARCH`).
- **Rust**: stable toolchain, MSRV 1.97 (`rust-version` in `Cargo.toml`).
- **Node privileges**: `--network host`, `NET_ADMIN` + `SYS_ADMIN` (or
  `--privileged`), and the containerd socket mounted (see `Dockerfile` comments /
  README "Container image").
- **External binaries on PATH/in image**: `nats-server`, `ctr` (containerd CLI),
  `ip`, `iptables`, `sysctl`, `ca-certificates`.
- **Air-gapped**: fully offline-capable; images preloaded into the `minga`
  containerd namespace via `ctr`.
