# Technology Stack

**Analysis Date:** 2026-11-29

## Languages

**Primary:**
- Rust, edition 2021, MSRV `1.97` (`Cargo.toml` `[workspace.package]`) - all of `crates/*`

**Secondary:**
- TypeScript / Astro - marketing/docs site in `site/` (`site/package.json`, `site/astro.config.mjs`)
- Shell - ops and release scripts in `scripts/` (`nats-upgrade-proof.sh`, `check-release-archive.sh`, `setup-talos-minga.sh`), `install.sh`
- YAML - Talos machine configs in `talos/`, CI in `.github/workflows/`
- Go - only as the external `nats-server` and `ctr` binaries, run as separate processes (never FFI; `docs/adr/0001-language-split.md`)

## Runtime

**Environment:**
- Native Linux binary (`x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu`; `.github/workflows/release.yml`)
- Async runtime: Tokio 1 (`features = ["full"]`)
- Toolchain: `rust-toolchain.toml` pins `stable` with `rustfmt`, `clippy`
- Container image: `Dockerfile` on `ubuntu:24.04`, adds `iproute2`, `iptables`, `procps`, `ca-certificates`; ships `minga`, `minga-ctl`, `nats-server`, `ctr`

**Package Manager:**
- Cargo workspace (`members = ["crates/*"]`, resolver 2); lockfile `Cargo.lock` present
- npm for `site/`; lockfile `site/package-lock.json` present

## Frameworks

**Core:**
- tokio 1 - async runtime everywhere
- axum 0.7 - Docker-compatible HTTP API (`crates/minga-api/src/server.rs`), egress proxy (`crates/minga-egress`), metrics server (`crates/minga-telemetry/src/serve.rs`)
- hyper 1 / hyper-util 0.1 - low-level HTTP, unix-socket gRPC transport for containerd
- tonic 0.12 + prost 0.13 - containerd gRPC client (`crates/minga-node/src/containerd/`)
- openraft 0.9 (`serde`, `storage-v2`) - Raft consensus for desired state (`crates/minga-state`)
- async-nats 0.50 - NATS/JetStream event bus (`crates/minga-bus/src/nats.rs`)
- wasmtime 50 (cranelift, no default features) - Wasm sandbox runtime (`crates/minga-sandbox/src/wasmtime_rt.rs`)
- clap 4 (derive) - CLIs `minga` (`crates/minga-cli`) and `minga-ctl` (`crates/minga-ctl`)

**Testing:**
- Built-in `cargo test`; `testcontainers` 0.23 and `tempfile` 3 in workspace deps
- Integration tests in `crates/*/tests/` gated by env (`MINGA_REQUIRE_NATS`, `MINGA_REQUIRE_CONTAINERD`, `MINGA_TEST_NATS_URL`)

**Build/Dev:**
- rustfmt, clippy (`-D warnings`)
- `[profile.dev]` `debug = "line-tables-only"`, `split-debuginfo = "off"` (disk size on macOS)
- Site: Astro 7, ESLint 10, Prettier 3, TypeScript 5.9, Playwright (mermaid rendering via `rehype-mermaid`)

## Key Dependencies

**Critical:**
- `openraft` 0.9 + `redb` 2 - Raft log and state machine storage (`crates/minga-state/src/log_store.rs`, `store.rs`)
- `async-nats` 0.50, `nats-jwt-rs` 0.1.1, `nkeys` 0.4.5 - bus client and per-tenant NATS JWT/credentials minting (`crates/minga-api/src/nats_credentials.rs`, `crates/minga-cli/src/sidecar.rs`)
- `rustls` 0.23 (ring), `tokio-rustls` 0.26, `rustls-pemfile` 2, `rcgen` 0.13, `x509-parser` 0.16 - mTLS for Raft, API, NATS; internal CA (`minga tls init-ca`)
- `x25519-dalek` 2 - WireGuard key generation (`crates/minga-net/src/wireguard.rs`)
- `aws-sigv4` 1.6.6, `aws-credential-types`, `aws-smithy-runtime-api` - SigV4 signing in the egress proxy (`crates/minga-egress/src/proxy.rs`)
- `serde_yaml` 0.9 + `serde_path_to_error` + `indexmap` - strict compose parsing (`crates/minga-compose`)

**Infrastructure:**
- `bincode` 2, `serde_json` - wire/state codecs (`crates/minga-state/src/codec.rs`, `crates/minga-bus`)
- `reqwest` 0.12 (no default TLS; `rustls-tls` enabled in `minga-cli`, `minga-ctl`)
- `tracing`, `tracing-subscriber` (env-filter, json), `tracing-appender`, `prometheus` 0.13 - `crates/minga-telemetry`
- `hmac`, `sha2` - join tokens (`crates/minga-state/src/join_token.rs`)
- `lru`, `regex`, `ipnet`, `shlex`, `libc`, `rpassword`
- Note: `crates/minga-telemetry/Cargo.toml` pins some deps directly (`thiserror = "1.0"`, `prometheus`, `tracing`) instead of `.workspace = true`; workspace uses `thiserror` 2

## Configuration

**Environment:**
- Systemd unit `scripts/minga.service` reads `/etc/minga/minga.env`; template `scripts/minga.env.example`
- Key vars: `MINGA_ROLE`, `MINGA_NODE_ID`, `MINGA_BIND`, `MINGA_EXTRA_ARGS`, `MINGA_API_TOKEN`, `MINGA_JOIN_TOKEN_KEY_FILE`, `MINGA_NODE_JOIN_TOKEN_FILE`, `MINGA_METRICS_BIND`, `MINGA_OVERLAY_SUPERNET`, `MINGA_TENANT_ID`, `MINGA_NATS_*` (URL, TOKEN, REPLICAS, TLS_CA/CERT/KEY/SERVER_NAME, OPERATOR_JWT, RESOLVER_DIR, ACCOUNT_JWT_FILE, ACCOUNT_SEED_FILE, TENANT_SIGNER_DIR, SYS_CREDENTIALS_FILE, CREDENTIALS_FILE, SERVER_BIN)
- containerd socket is the `--containerd-socket` flag (fixed to `/run/containerd/containerd.sock` in `scripts/minga.service`), not an env var
- Worker refuses to start with manager-only vars set; manager refuses non-loopback Raft/API bind without TLS/token
- `minga-ctl`: `MINGA_CTL_ENDPOINT`, `MINGA_CTL_TOKEN`, `MINGA_CTL_CONTEXT`, contexts in `crates/minga-ctl/src/config.rs`

**Build:**
- `Cargo.toml` (workspace deps), `rust-toolchain.toml`, `Dockerfile`, `site/astro.config.mjs`, `site/tsconfig.json`, `site/eslint.config.js`

## Platform Requirements

**Development:**
- Rust stable >= 1.97; `nats-server` binary for bus tests (use own port, not 4222 locally); containerd for daemon-backed node tests
- >= 30 GB free per build lane, `CARGO_INCREMENTAL=0`, per-worktree `target/` (`AGENTS.md`)

**Production:**
- Linux hosts (bare metal, VM, Talos via `talos/*.yaml`), edge/on-prem/air-gapped
- containerd 2.x (release bundles `ctr` `v2.1.4`), nats-server `v2.15.3` (`release.yml`), kernel WireGuard + `wg`, `ip`, `iptables`/`nft`
- Container mode: `--network host`, `NET_ADMIN`+`SYS_ADMIN`, containerd socket mounted
- Firecracker requires KVM (`/dev/kvm`); runtime is a stub

---

*Stack analysis: 2026-11-29*
