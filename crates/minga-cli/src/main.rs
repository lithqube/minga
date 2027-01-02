mod bus;
mod deploy;
mod mcp;
mod private;
mod sidecar;
mod state;

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};
use minga_compose::{DeployMode, LoadOptions, Loaded};
use sidecar::{ClusterTls, NatsJwtAuth, NatsSidecar, ServerTls, SidecarOptions};

/// Minga: single-binary orchestrator for edge, on-prem and air-gapped sites.
#[derive(Parser)]
#[command(name = "minga", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run this node in the manager role (scheduler + supervisor).
    Manager(Box<ManagerArgs>),
    /// Run this node in the worker role (supervisor only).
    Worker(Box<WorkerArgs>),
    /// Check a Compose file and print what would be deployed.
    Validate(ComposeArgs),
    /// Deploy a Compose file as a stack.
    Deploy {
        #[command(flatten)]
        compose: ComposeArgs,
        /// Stack name.
        stack: String,
        /// URL of a `minga api` server. Can also be set via MINGA_API_URL.
        #[arg(long, env = "MINGA_API_URL", default_value = "http://127.0.0.1:2375")]
        api_url: String,
        /// Bearer token when the API requires one (MINGA_API_TOKEN).
        #[arg(long, env = "MINGA_API_TOKEN")]
        api_token: Option<String>,
        /// Seconds to wait for tasks to be placed before failing.
        #[arg(long, default_value = "30")]
        wait: u64,
    },
    /// Back up and restore desired state (services, networks, volumes).
    State {
        #[command(subcommand)]
        cmd: StateCommand,
    },
    /// Overlay network management.
    Net {
        #[command(subcommand)]
        cmd: NetCommand,
    },
    /// WireGuard key and config utilities.
    Wg {
        #[command(subcommand)]
        cmd: WgCommand,
    },
    /// Cluster PKI: issue the CA and node certificates for Raft mTLS.
    Tls {
        #[command(subcommand)]
        cmd: TlsCommand,
    },
    /// Node-local secret store.
    Secret {
        #[command(subcommand)]
        cmd: SecretCommand,
    },
    /// Retired command. The Docker Engine API runs in the manager.
    /// Use `minga manager --api-bind` instead.
    Api,
    /// Dry-run or apply the v1.2.0 worker-voter migration.
    MigrateV1(MigrateV1Args),
    /// Agent sandbox management.
    Sandbox {
        #[command(subcommand)]
        cmd: SandboxCommand,
    },
    /// Run the LLM egress proxy server.
    Egress(EgressArgs),
    /// Agent workload management.
    Agent {
        #[command(subcommand)]
        cmd: AgentCommand,
    },
    /// Run a tenant-scoped Model Context Protocol server over stdio.
    Mcp {
        #[command(subcommand)]
        cmd: McpCommand,
    },
    /// Show logs for a task.
    Logs {
        /// Task ID (e.g. plant-7.web.1).
        task_id: String,
        /// Follow log output (like `tail -f`).
        #[arg(short = 'f', long)]
        follow: bool,
        /// Number of lines to show from the end (0 = all).
        #[arg(long, default_value = "100")]
        tail: usize,
        /// NATS server URL (e.g. nats://localhost:4222).
        #[arg(long, env = "MINGA_NATS_URL")]
        nats_url: Option<String>,
    },
    /// Container image management.
    Image {
        #[command(subcommand)]
        cmd: ImageCommand,
    },
}

#[derive(Subcommand)]
enum StateCommand {
    /// Export desired state as JSON. The file holds service environment
    /// values: keep it private.
    Export {
        /// Write to FILE (mode 0600) instead of stdout.
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// Overwrite FILE if it exists.
        #[arg(long, requires = "output")]
        force: bool,
        #[command(flatten)]
        api: StateApiArgs,
    },
    /// Import a file written by `minga state export`.
    Import {
        file: PathBuf,
        /// Replace services that already exist instead of failing.
        #[arg(long)]
        overwrite: bool,
        #[command(flatten)]
        api: StateApiArgs,
    },
}

#[derive(Args)]
struct StateApiArgs {
    /// URL of a `minga api` server. Can also be set via MINGA_API_URL.
    #[arg(long, env = "MINGA_API_URL", default_value = "http://127.0.0.1:2375")]
    api_url: String,
    /// Bearer token when the API requires one (MINGA_API_TOKEN).
    #[arg(long, env = "MINGA_API_TOKEN")]
    api_token: Option<String>,
}

#[derive(Args)]
struct MigrateV1Args {
    /// Manager voter ID to retain (repeat for each manager).
    #[arg(long = "manager-id", required = true)]
    manager_ids: Vec<u64>,
    /// Manager API URL.
    #[arg(long, env = "MINGA_API_URL", default_value = "http://127.0.0.1:2375")]
    api_url: String,
    /// Admin bearer token (MINGA_API_TOKEN).
    #[arg(long, env = "MINGA_API_TOKEN")]
    api_token: Option<String>,
    /// Apply the membership change; without this flag, only print the plan.
    #[arg(long)]
    apply: bool,
}

impl From<StateApiArgs> for state::ApiOptions {
    fn from(a: StateApiArgs) -> Self {
        Self {
            api_url: a.api_url,
            api_token: a.api_token,
        }
    }
}

#[derive(Subcommand)]
enum AgentCommand {
    /// List running agent tasks (reads from the event bus KV).
    Ls {
        /// NATS server URL (e.g. nats://localhost:4222).
        #[arg(long, env = "MINGA_NATS_URL")]
        nats_url: Option<String>,
    },
}

#[derive(Subcommand)]
enum McpCommand {
    /// Start the read-only MCP server using a tenant API client certificate.
    Serve(McpServeArgs),
}

#[derive(Args)]
struct McpServeArgs {
    /// HTTPS URL of the Minga manager API.
    #[arg(long, env = "MINGA_API_URL")]
    api_url: String,
    /// CA certificate that issued the manager API server certificate.
    #[arg(long, env = "MINGA_API_CA")]
    ca_cert: PathBuf,
    /// Tenant-scoped API client certificate (PEM).
    #[arg(long, env = "MINGA_CLIENT_CERT")]
    client_cert: PathBuf,
    /// Private key for the API client certificate (PEM, mode 0600).
    #[arg(long, env = "MINGA_CLIENT_KEY")]
    client_key: PathBuf,
}

#[derive(Subcommand)]
enum ImageCommand {
    /// Pull an image from a registry into the Minga containerd namespace.
    Pull {
        /// Image reference (e.g. ghcr.io/org/app:latest or nginx:1.27).
        /// Credentials come from the Docker config (`docker login`'s inline
        /// auths, `credsStore` or `credHelpers`); they go to containerd over
        /// its API, never on a command line.
        image_ref: String,
        /// Path to the containerd gRPC socket.
        #[arg(long, default_value = "/run/containerd/containerd.sock")]
        containerd_socket: String,
    },
    /// Reclaim unused images from the Minga containerd namespace.
    ///
    /// Lists what would be removed and removes nothing without `--yes`.
    /// Never removes an image a container on this node uses, or one named
    /// on stdin (one reference per line; `minga-ctl image prune` sends the
    /// service and task images). An image pulled with `minga image pull`
    /// is kept unless `--all` is given, because an air-gapped node cannot
    /// pull it again. With `--yes`, each removed image's snapshots are
    /// deleted first, freeing their disk. On stdout: one image reference
    /// per line, the ones that would be (or were) removed; prose goes to
    /// stderr.
    Prune {
        /// Also remove preloaded images that no service references.
        #[arg(long)]
        all: bool,
        /// Actually remove; without it the command only lists.
        #[arg(long)]
        yes: bool,
        /// Path to the containerd gRPC socket.
        #[arg(long, default_value = "/run/containerd/containerd.sock")]
        containerd_socket: String,
    },
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum NodeCertificateRole {
    Manager,
    Worker,
}

#[derive(Subcommand)]
enum TlsCommand {
    /// Create a cluster CA: writes ca.pem and ca-key.pem.
    ///
    /// The CA key is the cluster's root of trust — keep it offline.
    /// Refuses to overwrite existing files.
    InitCa {
        /// Directory to write ca.pem and ca-key.pem into.
        #[arg(long)]
        dir: String,
    },
    /// Generate a 32-byte join-token signing key; copy it securely to every manager.
    InitJoinKey {
        /// File to create with mode 0600. Refuses to overwrite an existing file.
        #[arg(long)]
        out: String,
    },
    /// Issue a node certificate with the Raft SAN and a NATS user identity.
    IssueNode {
        /// Directory containing ca.pem and ca-key.pem.
        #[arg(long)]
        ca_dir: String,
        /// Directory to write node.pem and node-key.pem into.
        #[arg(long)]
        out_dir: String,
        /// Node ID bound to the certificate's NATS identity.
        #[arg(long)]
        node_id: u64,
        /// NATS role authorized by the certificate.
        #[arg(long, value_enum)]
        role: NodeCertificateRole,
    },
    /// Issue an API client certificate (CN caller, OU role, O tenant).
    IssueClient {
        /// Directory containing ca.pem and ca-key.pem.
        #[arg(long)]
        ca_dir: String,
        /// Directory to write <cn>.pem and <cn>-key.pem into.
        #[arg(long)]
        out_dir: String,
        /// Caller name in the certificate's common name.
        #[arg(long)]
        cn: String,
        /// API role encoded as the organizational unit.
        #[arg(long, value_parser = clap::builder::PossibleValuesParser::new(minga_api::auth::ApiRole::NAMES))]
        role: String,
        /// Tenant ID encoded as the organization; use '*' for cluster operator.
        #[arg(long)]
        tenant: String,
    },
}

#[derive(Subcommand)]
enum NetCommand {
    /// Create a new overlay network.
    Create {
        /// Network name.
        name: String,
        /// Subnet CIDR (e.g. 10.100.0.0/24). If omitted, the first /24 of 10.100.0.0/16.
        #[arg(long)]
        subnet: Option<String>,
    },
    /// Show CIDR information for a subnet.
    Inspect {
        /// CIDR string (e.g. 10.100.0.0/24).
        cidr: String,
    },
}

#[derive(Subcommand)]
enum WgCommand {
    /// Generate a new WireGuard keypair.
    Keygen,
    /// Show the public key derived from a private key.
    Pubkey {
        /// Base64-encoded private key.
        private_key: String,
    },
    /// Generate a sample WireGuard interface config.
    Config {
        /// Private key (base64). If omitted, a new keypair is generated.
        #[arg(long)]
        private_key: Option<String>,
        /// Listen port (default 51820).
        #[arg(long, default_value = "51820")]
        listen_port: u16,
        /// Overlay IP with CIDR (e.g. 10.100.0.1/24).
        #[arg(long)]
        address: String,
        /// Peer as public_key=endpoint=allowed_ips (repeatable).
        #[arg(long = "peer")]
        peers: Vec<String>,
    },
}

/// Flags both roles take.
#[derive(Args)]
struct CommonNodeArgs {
    /// This node's Raft ID.
    #[arg(long)]
    node_id: u64,
    /// Tenant bound to this node's NATS credentials and leases.
    #[arg(long, env = "MINGA_TENANT_ID", default_value = "default")]
    tenant_id: String,
    /// Data directory: manager Raft state (raft_log.redb, state.redb), plus
    /// node-local files. Workers open no Raft files.
    #[arg(long, default_value = "/var/lib/minga")]
    data_dir: String,
    /// Node label as key=value (repeatable). Advertised to the cluster and
    /// usable in placement constraints (e.g. node.labels.gpu == true).
    #[arg(long = "label")]
    labels: Vec<String>,
    /// Reconcile interval in seconds.
    #[arg(long, default_value = "2")]
    interval: u64,
    /// NATS server URL (e.g. nats://localhost:4222, or tls://… with the
    /// MINGA_NATS_TLS_* variables). If not set, a manager spawns its own
    /// sidecar; workers must set it. Can
    /// also be set via the MINGA_NATS_URL environment variable.
    #[arg(long, env = "MINGA_NATS_URL")]
    nats_url: Option<String>,
    /// NATS token for development token-authenticated connections. Set the
    /// same token on manager and worker; certificate mapping replaces tokens.
    #[arg(long, env = "MINGA_NATS_TOKEN")]
    nats_token: Option<String>,
    /// Directory holding the node-local secret store. Secrets are
    /// provisioned there by the operator; values never travel through
    /// Raft or the event bus.
    #[arg(long, default_value = "/var/lib/minga/secrets")]
    secret_store: String,
    /// Container runtime: `containerd` (real containers via containerd's gRPC
    /// API) or `mock` (in-memory: reports tasks running without starting
    /// anything, for tests). Required, so a node never runs `mock` by default.
    #[arg(long)]
    runtime: String,
    /// Path to the containerd gRPC socket (used with --runtime containerd).
    #[arg(long, default_value = "/run/containerd/containerd.sock")]
    containerd_socket: String,
    /// Agent sandbox runtime: `mock` (in-memory, for testing) or `wasmtime`
    /// (real WASM execution). Set to enable agent workload support.
    #[arg(long)]
    sandbox_runtime: Option<String>,
    /// Base directory for resolving agent WASM module paths.
    #[arg(long, default_value = "/var/lib/minga/modules")]
    module_dir: String,
    /// Repeatable roots whose `<DIR>/<tenant-id>/` subtree may be exposed
    /// read-only to this node's agent sandboxes.
    #[arg(long = "agent-dir-root", value_name = "DIR")]
    agent_dir_roots: Vec<PathBuf>,
    /// Lets a tenant other than `default` bind-mount `<DIR>/<tenant-id>/<name>`
    /// and nothing else; without it those tenants get no bind mounts. Set the
    /// same absolute path on every manager and on that tenant's workers.
    #[arg(long, value_name = "DIR", value_parser = absolute_dir)]
    tenant_bind_root: Option<PathBuf>,
    /// Runs the egress proxy on this address (opt-in, e.g. 0.0.0.0:8080;
    /// the port must be fixed and nonzero). With a wildcard bind tasks reach
    /// it on their bridge gateway at this port; on Linux an nft rule closes
    /// the port to everything but loopback and task bridges. Services with
    /// egress routes are placed only on nodes with a wildcard bind; a
    /// loopback bind serves host-local agents only.
    #[arg(long)]
    egress_bind: Option<String>,
    /// Repeatable CIDR a tenant egress route may reach although it is
    /// loopback, link-local, private, unspecified or multicast (refused by
    /// default), e.g. an on-prem model gateway.
    #[arg(long = "egress-allow-cidr", value_name = "CIDR")]
    egress_allow_cidrs: Vec<ipnet::IpNet>,
    /// Upstream LLM API URL for the egress proxy.
    #[arg(long, default_value = "https://api.openai.com")]
    egress_upstream: String,
    /// Secret ID in --secret-store holding the upstream API key. The egress
    /// proxy injects it; agents never hold it.
    #[arg(long)]
    egress_credential: Option<String>,
    /// Header the egress proxy sends the key in.
    #[arg(long, default_value = "authorization", value_parser = ["authorization", "x-api-key"])]
    egress_credential_header: String,
    /// Bind address for `/metrics`, `/healthz` and `/readyz`
    /// (e.g. 0.0.0.0:9100). Not served when unset.
    #[arg(long, env = "MINGA_METRICS_BIND")]
    metrics_bind: Option<String>,
    /// Range each network's /24 is allocated from (by the Raft leader).
    /// Refused when it overlaps one of this host's routes.
    #[arg(long, env = "MINGA_OVERLAY_SUPERNET", default_value = minga_net::DEFAULT_SUPERNET)]
    overlay_supernet: String,
    /// WireGuard UDP listen port on this node.
    #[arg(
        long,
        default_value_t = minga_net::DEFAULT_WG_PORT,
        value_parser = clap::value_parser!(u16).range(1..)
    )]
    wg_listen: u16,
    /// Reachable WireGuard endpoint; managers require it in multi-node clusters,
    /// while workers omit it when behind NAT.
    #[arg(long)]
    wg_endpoint: Option<String>,
    /// WireGuard interface MTU when the mesh is active.
    #[arg(long, default_value_t = 1420, value_parser = clap::value_parser!(u16).range(1..))]
    wg_mtu: u16,
}

/// Flags only a manager takes. A worker is parsed without these, so clap refuses them and
/// `reject_foreign_role_env` refuses their environment variables.
#[derive(Args, Default)]
struct ManagerOnlyArgs {
    /// Manager only: address to bind the Raft RPC server (e.g. 0.0.0.0:50051).
    #[arg(long, env = "MINGA_BIND")]
    bind: Option<String>,
    /// Manager only: peer node as id=address (repeatable). Include all other
    /// nodes when bootstrapping; cannot be combined with --join.
    #[arg(long = "peer")]
    peers: Vec<String>,
    /// Manager only: start uninitialized and wait to be added to a cluster.
    #[arg(long)]
    join: bool,
    /// Manager only: PEM file with the cluster CA certificate. Enables mTLS on
    /// the Raft transport; all three raft-tls flags are required together.
    #[arg(long)]
    raft_tls_ca: Option<String>,
    /// Manager only: PEM file with this node's Raft certificate (SAN
    /// `minga-manager-<id>`, from `minga tls issue-node --role manager`).
    #[arg(long)]
    raft_tls_cert: Option<String>,
    /// Manager only: PEM file with this node's Raft private key.
    #[arg(long)]
    raft_tls_key: Option<String>,
    /// Manager only: certificate presented by clients connecting to the Docker API.
    #[arg(long)]
    api_tls_cert: Option<String>,
    /// Manager only: private key for --api-tls-cert.
    #[arg(long)]
    api_tls_key: Option<String>,
    /// Manager only: CA certificate used to verify API client certificates.
    #[arg(long)]
    api_client_ca: Option<String>,
    /// Manager only: client-facing TLS certificate for the built-in NATS
    /// sidecar; client certificates are required for transport while
    /// operator/JWT credentials authorize users.
    #[arg(long)]
    nats_server_cert: Option<String>,
    /// Manager only: private key for --nats-server-cert.
    #[arg(long)]
    nats_server_key: Option<String>,
    /// Manager only: CA that signs NATS client certificates.
    #[arg(long)]
    nats_client_ca: Option<String>,
    /// Manager only: address for the built-in sidecar listener (non-loopback
    /// requires TLS).
    #[arg(long)]
    nats_listen_addr: Option<String>,
    /// Manager only: existing NATS cluster route to join (repeatable,
    /// `nats://host:6222`).
    #[arg(long = "nats-cluster-route")]
    nats_cluster_routes: Vec<String>,
    /// Manager only: route TLS certificate, private key and peer CA (all
    /// required together).
    #[arg(long)]
    nats_cluster_cert: Option<String>,
    /// Manager only: route TLS private key.
    #[arg(long)]
    nats_cluster_key: Option<String>,
    /// Manager only: route TLS peer CA.
    #[arg(long)]
    nats_cluster_ca: Option<String>,
    /// Manager only: NATS cluster route listener port (requires route TLS).
    #[arg(long)]
    nats_cluster_port: Option<u16>,
    /// Manager only: copies kept of event, status, lease, and assignment streams/buckets.
    /// Set 3 (or 5) on a NATS cluster of at least that many servers so
    /// losing one server loses no bus state; logs stay at one copy. Only
    /// raises: a node left at 1 never shrinks what another node raised.
    /// Needs an external or sidecar NATS cluster.
    #[arg(long, env = "MINGA_NATS_REPLICAS", value_parser = clap::value_parser!(u8).range(1..=5))]
    nats_replicas: Option<u8>,
    /// Manager only: JetStream file store cap, e.g. 8GB (suffixes KB–TB are
    /// powers of 1024, as nats-server reads them; a plain number is bytes).
    /// With the bundled sidecar this is the server's `max_file_store`; either
    /// way it is also the cap tenant creation is checked against: a tenant
    /// whose stream reservations would exceed it is refused with 409, so
    /// raising this flag raises both the store and the tenant limit.
    #[arg(long, env = "MINGA_NATS_MAX_FILE_STORE", default_value = "8GB")]
    nats_max_file_store: String,
    /// Manager only: bind address for the Docker Engine API (default 0.0.0.0:2375).
    #[arg(long)]
    api_bind: Option<String>,
    /// Manager only: token required on API requests. Prefer MINGA_API_TOKEN to keep it out of process listings.
    #[arg(long, env = "MINGA_API_TOKEN")]
    api_token: Option<String>,
    /// Manager only: owner-only 32-byte join-token signing key; use the same key on every manager.
    #[arg(long, env = "MINGA_JOIN_TOKEN_KEY_FILE")]
    join_token_key_file: Option<String>,
    /// Manager only: owner-only NATS operator JWT used by the built-in full resolver.
    #[arg(long, env = "MINGA_NATS_OPERATOR_JWT")]
    nats_operator_jwt: Option<String>,
    /// Manager only: full account resolver directory for the built-in sidecar.
    #[arg(long, env = "MINGA_NATS_RESOLVER_DIR")]
    nats_resolver_dir: Option<String>,
    /// Manager only: owner-only control-plane account JWT.
    #[arg(long, env = "MINGA_NATS_ACCOUNT_JWT_FILE")]
    nats_account_jwt_file: Option<String>,
    /// Manager only: owner-only control-plane account identity NKey seed.
    #[arg(long, env = "MINGA_NATS_ACCOUNT_SEED_FILE")]
    nats_account_seed_file: Option<String>,
    /// Manager only: owner-only directory containing `{tenant-id}` scoped signer seed files.
    #[arg(long, env = "MINGA_NATS_TENANT_SIGNER_DIR")]
    nats_tenant_signer_dir: Option<String>,
    /// Manager only: owner-only credentials for a user in the NATS system account.
    #[arg(long, env = "MINGA_NATS_SYS_CREDENTIALS_FILE")]
    nats_sys_credentials_file: Option<String>,
}

/// Flags only a worker takes.
#[derive(Args, Default)]
struct WorkerOnlyArgs {
    /// Worker only: owner-only file containing the worker's tenant-bound join token.
    #[arg(long, env = "MINGA_NODE_JOIN_TOKEN_FILE")]
    join_token_file: Option<String>,
}

#[derive(Args)]
struct ManagerArgs {
    #[command(flatten)]
    common: CommonNodeArgs,
    #[command(flatten)]
    manager: ManagerOnlyArgs,
}

#[derive(Args)]
struct WorkerArgs {
    #[command(flatten)]
    common: CommonNodeArgs,
    #[command(flatten)]
    worker: WorkerOnlyArgs,
}

/// What `run_node` reads: the common flags plus the role-only groups, the other
/// role's group left at its defaults.
struct NodeArgs {
    common: CommonNodeArgs,
    manager: ManagerOnlyArgs,
    worker: WorkerOnlyArgs,
}

impl std::ops::Deref for NodeArgs {
    type Target = CommonNodeArgs;
    fn deref(&self) -> &CommonNodeArgs {
        &self.common
    }
}

impl From<ManagerArgs> for NodeArgs {
    fn from(args: ManagerArgs) -> Self {
        Self {
            common: args.common,
            manager: args.manager,
            worker: WorkerOnlyArgs::default(),
        }
    }
}

impl From<WorkerArgs> for NodeArgs {
    fn from(args: WorkerArgs) -> Self {
        Self {
            common: args.common,
            manager: ManagerOnlyArgs::default(),
            worker: args.worker,
        }
    }
}

#[derive(Args)]
struct ComposeArgs {
    /// Path to the Compose file.
    #[arg(short = 'c', long, default_value = "compose.yaml")]
    compose_file: String,
    /// Profile to enable; repeat for several, or use `*` for all.
    #[arg(short, long = "profile")]
    profiles: Vec<String>,
}

#[derive(Subcommand)]
enum SandboxCommand {
    /// Run a WASM module in a sandbox (one-shot).
    Run {
        /// Path to the .wasm or .wat file.
        #[arg(long)]
        module: String,
        /// Input data (string). Use @file to read from a file.
        #[arg(long, default_value = "")]
        input: String,
        /// Fuel limit (instruction budget).
        #[arg(long, default_value = "1000000000")]
        fuel: u64,
        /// Timeout in seconds.
        #[arg(long, default_value = "30")]
        timeout: u64,
    },
    /// Show available sandbox runtimes.
    Info,
}

#[derive(Args)]
struct EgressArgs {
    /// Address to bind the egress proxy (e.g. 0.0.0.0:8080).
    #[arg(long, default_value = "0.0.0.0:8080")]
    bind: String,
    /// Upstream LLM API base URL.
    #[arg(long, default_value = "https://api.openai.com")]
    upstream: String,
    /// Default token budget per workload.
    #[arg(long, default_value = "1000000")]
    default_budget: u64,
    /// Budget window in seconds.
    #[arg(long, default_value = "3600")]
    budget_window: u64,
    /// Disable response caching.
    #[arg(long)]
    no_cache: bool,
    /// Directory holding the node-local secret store.
    #[arg(long, default_value = "/var/lib/minga/secrets")]
    secret_store: String,
    /// Secret ID in --secret-store holding the upstream API key, injected
    /// into every upstream request.
    #[arg(long)]
    credential: Option<String>,
    /// Header the key is sent in.
    #[arg(long, default_value = "authorization", value_parser = ["authorization", "x-api-key"])]
    credential_header: String,
}

/// Reads the egress proxy's upstream key from the node secret store.
fn load_upstream_auth(
    secret_store: &str,
    secret_id: Option<&str>,
    header: &str,
) -> Result<Option<minga_egress::UpstreamAuth>, String> {
    let Some(id) = secret_id else {
        return Ok(None);
    };
    let key = minga_node::secrets::SecretStore::new(secret_store)
        .read_value(id)
        .map_err(|e| e.to_string())?;
    if key.is_empty() {
        return Err(format!("secret `{id}` is empty"));
    }
    Ok(Some(match header {
        "authorization" => minga_egress::UpstreamAuth::Bearer(key),
        _ => minga_egress::UpstreamAuth::ApiKey(key),
    }))
}

/// Parses `--peer id=address` into a BTreeMap.
fn parse_peers(raw: &[String]) -> Result<BTreeMap<u64, String>, String> {
    let mut peers = BTreeMap::new();
    for p in raw {
        let (id, addr) = p
            .split_once('=')
            .ok_or_else(|| format!("invalid peer {p:?}, expected id=address"))?;
        let id: u64 = id
            .parse()
            .map_err(|_| format!("invalid peer id {id:?}, expected a number"))?;
        peers.insert(id, addr.to_string());
    }
    Ok(peers)
}

/// Keeps the metrics port's `/readyz` current. Raft readiness is
/// [`minga_state::StateStore::raft_ready`], the quorum check the API's `/readyz` uses.
async fn probe_readiness(
    state: Option<Arc<minga_state::StateStore>>,
    bus: Arc<dyn minga_bus::EventBus>,
    ready: minga_telemetry::ReadyState,
    tenant_id: String,
    node_id: u64,
) {
    loop {
        // A worker holds no Raft state, so only the bus decides its readiness.
        ready.set_raft_ready(state.as_ref().is_none_or(|state| state.raft_ready()));
        ready.set_bus_connected(bus.is_tenant_node_alive(&tenant_id, node_id).await.is_ok());
        if let Some(state) = &state {
            minga_telemetry::METRICS
                .raft_leader
                .set(if state.is_leader().await { 1.0 } else { 0.0 });
            let raft = state.raft_metrics_snapshot();
            minga_telemetry::METRICS.record_raft_state(
                raft.term,
                raft.commit_index,
                raft.applied_index,
                raft.replication_lag,
            );
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// Opens the cluster state store, with mTLS when the three raft-tls
/// flags are present. Partial TLS flags are a hard error.
#[allow(clippy::too_many_arguments)]
async fn open_store(
    node_id: u64,
    bind: &str,
    data_dir: &str,
    peers: BTreeMap<u64, String>,
    ca: &Option<String>,
    cert: &Option<String>,
    key: &Option<String>,
    join: bool,
) -> Result<Arc<minga_state::StateStore>, String> {
    let store = match (ca, cert, key) {
        (Some(ca), Some(cert), Some(key)) => {
            let tls = minga_state::network::RaftTlsConfig {
                ca_cert: ca.into(),
                cert: cert.into(),
                key: key.into(),
            };
            if join {
                minga_state::StateStore::open_join_secure(node_id, bind, data_dir, tls).await
            } else {
                minga_state::StateStore::open_secure(node_id, bind, data_dir, peers, tls).await
            }
        }
        (None, None, None) => {
            if !is_loopback_bind(bind) {
                return Err(format!(
                    "Raft would listen in plaintext on {bind}, where any peer that can reach it \
                     could write cluster state, API token or not. Set --raft-tls-ca, \
                     --raft-tls-cert and --raft-tls-key (`minga tls init-ca` / `issue-node`) or \
                     bind to loopback"
                ));
            }
            if join {
                minga_state::StateStore::open_join(node_id, bind, data_dir).await
            } else {
                minga_state::StateStore::open(node_id, bind, data_dir, peers).await
            }
        }
        _ => {
            return Err(
                "--raft-tls-ca, --raft-tls-cert and --raft-tls-key must be given together".into(),
            );
        }
    };
    store
        .map(Arc::new)
        .map_err(|e| format!("cannot open state store: {e}"))
}

/// Parses `--label key=value` into a map. Values may contain `=`.
fn parse_labels(raw: &[String]) -> Result<std::collections::HashMap<String, String>, String> {
    let mut labels = std::collections::HashMap::new();
    for l in raw {
        let (key, value) = l
            .split_once('=')
            .ok_or_else(|| format!("invalid label {l:?}, expected key=value"))?;
        if key.is_empty() {
            return Err(format!("invalid label {l:?}, key must not be empty"));
        }
        labels.insert(key.to_string(), value.to_string());
    }
    Ok(labels)
}

async fn run_mcp(cmd: McpCommand) -> ExitCode {
    match cmd {
        McpCommand::Serve(args) => {
            if let Err(error) = mcp::serve(args).await {
                eprintln!("error: {error}");
                ExitCode::FAILURE
            } else {
                ExitCode::SUCCESS
            }
        }
    }
}
#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    // Long-running roles log JSON for collectors; one-shot commands stay
    // human-readable.
    if matches!(cli.command, Command::Manager(_) | Command::Worker(_)) {
        minga_telemetry::init_logging();
    } else {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_writer(std::io::stderr)
            .init();
    }

    match cli.command {
        Command::Manager(args) => return run_node((*args).into(), true).await,
        Command::Worker(args) => return run_node((*args).into(), false).await,
        Command::Validate(args) => {
            let Some(loaded) = load(&args) else {
                return ExitCode::FAILURE;
            };
            let stack = loaded.project.name.as_deref().unwrap_or("validation");
            let project_dir = project_dir(&args.compose_file);
            if let Err(error) =
                minga_scheduler::translate_project(&loaded.project, stack, project_dir.as_deref())
            {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
            print_plan(&loaded);
        }
        Command::Deploy {
            compose,
            stack,
            api_url,
            api_token,
            wait,
        } => {
            let Some(loaded) = load(&compose) else {
                return ExitCode::FAILURE;
            };
            let project_dir = project_dir(&compose.compose_file);
            let translated = match minga_scheduler::translate_project(
                &loaded.project,
                &stack,
                project_dir.as_deref(),
            ) {
                Ok(t) => t,
                Err(e) => {
                    eprintln!("error: {e}");
                    return ExitCode::FAILURE;
                }
            };
            print_translated(&translated);
            let opts = deploy::DeployOptions {
                api_url,
                api_token,
                stack,
                wait: Duration::from_secs(wait),
            };
            if let Err(e) = deploy::deploy_stack(&translated, &opts).await {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        }
        Command::State { cmd } => {
            let result = match cmd {
                StateCommand::Export { output, force, api } => {
                    state::export(&api.into(), output.as_deref(), force).await
                }
                StateCommand::Import {
                    file,
                    overwrite,
                    api,
                } => state::import(&api.into(), &file, overwrite).await,
            };
            if let Err(e) = result {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        }
        Command::Net { cmd } => return run_net(cmd),
        Command::Wg { cmd } => return run_wg(cmd),
        Command::Tls { cmd } => return run_tls(cmd),
        Command::Secret { cmd } => return run_secret(cmd),
        Command::Api => {
            eprintln!("error: `minga api` was folded into the manager; use `minga manager --api-bind <ADDR>`");
            return ExitCode::FAILURE;
        }
        Command::Sandbox { cmd } => return run_sandbox(cmd).await,
        Command::Egress(args) => return run_egress(args).await,
        Command::MigrateV1(args) => return run_migrate_v1(args).await,
        Command::Agent { cmd } => return run_agent(cmd).await,
        Command::Mcp { cmd } => return run_mcp(cmd).await,
        Command::Logs {
            task_id,
            follow,
            tail,
            nats_url,
        } => {
            return run_logs(&task_id, follow, tail, nats_url.as_deref()).await;
        }
        Command::Image { cmd } => return run_image(cmd).await,
    }
    ExitCode::SUCCESS
}

/// Parses `--tenant-bind-root`. A relative path would mean a different
/// directory on each node.
fn absolute_dir(raw: &str) -> Result<PathBuf, String> {
    let path = PathBuf::from(raw);
    if path.is_absolute() {
        Ok(path)
    } else {
        Err(format!("`{raw}` is not an absolute path"))
    }
}

/// Parses `--overlay-supernet`, refusing one that overlaps this host's
/// routes. Off Linux there is no `/proc/net/route` and nothing to check.
fn overlay_supernet(raw: &str) -> Result<minga_net::Cidr, String> {
    let cidr = minga_net::Cidr::parse(raw).map_err(|e| format!("--overlay-supernet: {e}"))?;
    let routes = std::fs::read_to_string("/proc/net/route").unwrap_or_default();
    minga_net::cidr::check_supernet(&cidr, &routes)?;
    Ok(cidr)
}

async fn run_migrate_v1(args: MigrateV1Args) -> ExitCode {
    let selected = args
        .manager_ids
        .iter()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    if selected.len() != args.manager_ids.len() {
        eprintln!("error: --manager-id values must be unique");
        return ExitCode::FAILURE;
    }

    let url = format!("{}/minga/managers", args.api_url.trim_end_matches('/'));
    // The admin token must not reach an HTTP proxy. Build the client the same
    // way deploy.rs and state.rs do: no proxy, no redirects.
    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::none())
        .no_proxy()
        .build()
    {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: cannot build HTTP client: {e}");
            return ExitCode::FAILURE;
        }
    };
    let mut request = client.get(&url);
    if let Some(token) = &args.api_token {
        request = request.bearer_auth(token);
    }
    let response = match request.send().await {
        Ok(response) => response,
        Err(error) => {
            eprintln!("error: cannot list manager voters at {url}: {error}");
            return ExitCode::FAILURE;
        }
    };
    if !response.status().is_success() {
        let status = response.status();
        let detail = response.text().await.unwrap_or_default();
        eprintln!("error: manager voter query failed ({status}): {detail}");
        return ExitCode::FAILURE;
    }
    let current = match response.json::<Vec<u64>>().await {
        Ok(voters) => voters
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>(),
        Err(error) => {
            eprintln!("error: invalid manager voter response: {error}");
            return ExitCode::FAILURE;
        }
    };
    if selected.is_empty() || !selected.is_subset(&current) {
        eprintln!("error: --manager-id must name one or more current voters");
        return ExitCode::FAILURE;
    }
    let removed = current.difference(&selected).copied().collect::<Vec<_>>();
    println!("Current voters: {current:?}");
    println!("Managers to retain: {selected:?}");
    println!("Voters to remove: {removed:?}");
    if !args.apply {
        println!("Dry run only; pass --apply to commit this membership change.");
        return ExitCode::SUCCESS;
    }

    let mut request = client
        .post(format!("{url}/migrate-v1"))
        .json(&serde_json::json!({"manager_ids": args.manager_ids}));
    if let Some(token) = &args.api_token {
        request = request.bearer_auth(token);
    }
    match request.send().await {
        Ok(response) if response.status().is_success() => {
            println!("Manager voter migration committed.");
            ExitCode::SUCCESS
        }
        Ok(response) => {
            let status = response.status();
            let detail = response.text().await.unwrap_or_default();
            eprintln!("error: manager voter migration failed ({status}): {detail}");
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("error: manager voter migration request failed: {error}");
            ExitCode::FAILURE
        }
    }
}

/// Cluster PKI operations: CA creation and node certificate issuance.
#[derive(Subcommand)]
enum SecretCommand {
    /// Provision or rotate a secret on this node. The value is read from
    /// stdin so it never reaches argv or shell history.
    Put {
        /// Secret ID: `<stack>_<compose secret key>`.
        id: String,
        /// Directory holding the node-local secret store.
        #[arg(long, default_value = "/var/lib/minga/secrets")]
        secret_store: String,
    },
}

fn run_secret(cmd: SecretCommand) -> ExitCode {
    use std::io::Read;

    let SecretCommand::Put { id, secret_store } = cmd;
    let mut value = Vec::new();
    if let Err(e) = std::io::stdin().read_to_end(&mut value) {
        eprintln!("error: cannot read the secret value from stdin: {e}");
        return ExitCode::FAILURE;
    }
    if value.is_empty() {
        eprintln!("error: no secret value on stdin");
        return ExitCode::FAILURE;
    }
    match minga_node::secrets::SecretStore::new(&secret_store).put(&id, &value) {
        Ok(_) => {
            println!("secret `{id}` provisioned in {secret_store}");
            ExitCode::SUCCESS
        }
        Err(e) => {
            eprintln!("error: cannot write secret `{id}`: {e}");
            ExitCode::FAILURE
        }
    }
}

fn node_certificate_names(node_id: u64, role: NodeCertificateRole) -> Vec<String> {
    let identity = match role {
        NodeCertificateRole::Manager => format!("minga-manager-{node_id}"),
        NodeCertificateRole::Worker => format!("minga-worker-{node_id}"),
    };
    let mut names = vec![minga_state::network::MINGA_NODE_NAME.to_string(), identity];
    if matches!(role, NodeCertificateRole::Manager) {
        // A manager certificate from the route CA doubles as its route certificate.
        names.extend(["localhost".to_string(), sidecar::ROUTE_NAME.to_string()]);
    }
    names
}

fn valid_certificate_field(value: &str, max_len: usize) -> bool {
    !value.is_empty()
        && value.len() <= max_len
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

/// Every certificate in a PEM bundle, as DER.
fn pem_certificates(mut pem: &[u8]) -> Vec<Vec<u8>> {
    rustls_pemfile::certs(&mut pem)
        .filter_map(Result::ok)
        .map(|cert| cert.as_ref().to_vec())
        .collect()
}

fn write_new_file(
    path: &std::path::Path,
    contents: &[u8],
    private_key: bool,
) -> std::io::Result<()> {
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
    let mode = if private_key { 0o600 } else { 0o644 };
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(mode)
        .open(path)?;
    file.set_permissions(std::fs::Permissions::from_mode(mode))?;
    std::io::Write::write_all(&mut file, contents)
}

fn set_client_validity(params: &mut rcgen::CertificateParams) {
    // shortcut: fixed 30-day validity with no revocation, add --days and a CRL when rotation is needed.
    let now = time::OffsetDateTime::now_utc();
    params.not_before = now - time::Duration::days(1);
    params.not_after = now + time::Duration::days(29);
}

fn run_tls(cmd: TlsCommand) -> ExitCode {
    match cmd {
        TlsCommand::InitCa { dir } => {
            let dir = PathBuf::from(&dir);
            let ca_pem = dir.join("ca.pem");
            let ca_key_pem = dir.join("ca-key.pem");
            for path in [&ca_pem, &ca_key_pem] {
                if path.exists() {
                    eprintln!(
                        "error: {} already exists; refusing to overwrite",
                        path.display()
                    );
                    return ExitCode::FAILURE;
                }
            }
            let key = match rcgen::KeyPair::generate() {
                Ok(k) => k,
                Err(e) => {
                    eprintln!("error: key generation failed: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let mut params =
                rcgen::CertificateParams::new(Vec::<String>::new()).expect("ca params");
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            let ca = match params.self_signed(&key) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("error: CA self-signing failed: {e}");
                    return ExitCode::FAILURE;
                }
            };
            if let Err(e) = private::create_dir(&dir)
                .and_then(|()| std::fs::write(&ca_pem, ca.pem()))
                .and_then(|()| private::write_file(&ca_key_pem, key.serialize_pem().as_bytes()))
            {
                eprintln!("error: writing CA material: {e}");
                return ExitCode::FAILURE;
            }
            println!("cluster CA written to {}", dir.display());
            println!(
                "  keep {} offline; it signs every node",
                ca_key_pem.display()
            );
        }
        TlsCommand::InitJoinKey { out } => {
            use rand::RngCore;

            let path = PathBuf::from(out);
            let mut key = [0u8; 32];
            if let Err(error) = rand::rngs::OsRng.try_fill_bytes(&mut key) {
                eprintln!("error: join-token key generation failed: {error}");
                return ExitCode::FAILURE;
            }
            let result = write_new_file(&path, &key, true);
            key.fill(0);
            if let Err(error) = result {
                eprintln!(
                    "error: cannot create join-token key {}: {error}",
                    path.display()
                );
                return ExitCode::FAILURE;
            }
            println!("join-token signing key written to {}", path.display());
            println!("  securely copy this file to every manager");
        }
        TlsCommand::IssueNode {
            ca_dir,
            out_dir,
            node_id,
            role,
        } => {
            let ca_dir = PathBuf::from(&ca_dir);
            let out_dir = PathBuf::from(&out_dir);
            let read = |name: &str| -> Result<Vec<u8>, String> {
                std::fs::read(ca_dir.join(name))
                    .map_err(|e| format!("cannot read {name} from {}: {e}", ca_dir.display()))
            };
            let (ca_pem_raw, ca_key_raw) = match (read("ca.pem"), read("ca-key.pem")) {
                (Ok(a), Ok(b)) => (a, b),
                (Err(e), _) | (_, Err(e)) => {
                    eprintln!("error: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let ca_key =
                match rcgen::KeyPair::from_pem(std::str::from_utf8(&ca_key_raw).unwrap_or("")) {
                    Ok(k) => k,
                    Err(e) => {
                        eprintln!("error: parsing ca-key.pem: {e}");
                        return ExitCode::FAILURE;
                    }
                };
            let mut ca_params = match rcgen::CertificateParams::from_ca_cert_pem(
                std::str::from_utf8(&ca_pem_raw).unwrap_or(""),
            ) {
                Ok(p) => p,
                Err(e) => {
                    eprintln!("error: parsing ca.pem: {e}");
                    return ExitCode::FAILURE;
                }
            };
            ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            let ca = match ca_params.self_signed(&ca_key) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("error: re-creating CA: {e}");
                    return ExitCode::FAILURE;
                }
            };

            let key = match rcgen::KeyPair::generate() {
                Ok(k) => k,
                Err(e) => {
                    eprintln!("error: key generation failed: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let params = rcgen::CertificateParams::new(node_certificate_names(node_id, role))
                .expect("node params");
            let cert = match params.signed_by(&key, &ca, &ca_key) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("error: signing node certificate: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let node_pem = out_dir.join("node.pem");
            let node_key_pem = out_dir.join("node-key.pem");
            if let Err(e) = private::create_dir(&out_dir)
                .and_then(|()| std::fs::write(&node_pem, cert.pem()))
                .and_then(|()| private::write_file(&node_key_pem, key.serialize_pem().as_bytes()))
            {
                eprintln!("error: writing node material: {e}");
                return ExitCode::FAILURE;
            }
            println!("node certificate written to {}", out_dir.display());
            println!("  start the node with:");
            println!(
                "    --raft-tls-ca {} --raft-tls-cert {} --raft-tls-key {}",
                ca_dir.join("ca.pem").display(),
                node_pem.display(),
                node_key_pem.display()
            );
        }
        TlsCommand::IssueClient {
            ca_dir,
            out_dir,
            cn,
            role,
            tenant,
        } => {
            if !valid_certificate_field(&cn, 64) {
                eprintln!("error: --cn must contain 1-64 ASCII letters, digits, '.', '_' or '-'");
                return ExitCode::FAILURE;
            }
            if tenant != "*" && minga_state::types::Tenant::validate_id(&tenant).is_err() {
                eprintln!(
                    "error: --tenant must be '*' or a lowercase tenant ID using letters, digits, '-' or '_'"
                );
                return ExitCode::FAILURE;
            }
            let ca_dir = PathBuf::from(&ca_dir);
            let out_dir = PathBuf::from(&out_dir);
            let client_pem = out_dir.join(format!("{cn}.pem"));
            let client_key_pem = out_dir.join(format!("{cn}-key.pem"));
            for path in [&client_pem, &client_key_pem] {
                if path.exists() {
                    eprintln!(
                        "error: {} already exists; refusing to overwrite",
                        path.display()
                    );
                    return ExitCode::FAILURE;
                }
            }
            let read = |name: &str| -> Result<Vec<u8>, String> {
                std::fs::read(ca_dir.join(name))
                    .map_err(|e| format!("cannot read {name} from {}: {e}", ca_dir.display()))
            };
            let (ca_pem_raw, ca_key_raw) = match (read("ca.pem"), read("ca-key.pem")) {
                (Ok(cert), Ok(key)) => (cert, key),
                (Err(error), _) | (_, Err(error)) => {
                    eprintln!("error: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let ca_key =
                match rcgen::KeyPair::from_pem(std::str::from_utf8(&ca_key_raw).unwrap_or("")) {
                    Ok(key) => key,
                    Err(error) => {
                        eprintln!("error: parsing ca-key.pem: {error}");
                        return ExitCode::FAILURE;
                    }
                };
            let mut ca_params = match rcgen::CertificateParams::from_ca_cert_pem(
                std::str::from_utf8(&ca_pem_raw).unwrap_or(""),
            ) {
                Ok(params) => params,
                Err(error) => {
                    eprintln!("error: parsing ca.pem: {error}");
                    return ExitCode::FAILURE;
                }
            };
            ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            let ca = match ca_params.self_signed(&ca_key) {
                Ok(ca) => ca,
                Err(error) => {
                    eprintln!("error: loading signing CA: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let key = match rcgen::KeyPair::generate() {
                Ok(key) => key,
                Err(error) => {
                    eprintln!("error: key generation failed: {error}");
                    return ExitCode::FAILURE;
                }
            };
            let mut params = match rcgen::CertificateParams::new(Vec::<String>::new()) {
                Ok(params) => params,
                Err(error) => {
                    eprintln!("error: building client certificate: {error}");
                    return ExitCode::FAILURE;
                }
            };
            set_client_validity(&mut params);
            params.distinguished_name = rcgen::DistinguishedName::new();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, cn.as_str());
            params
                .distinguished_name
                .push(rcgen::DnType::OrganizationalUnitName, role.as_str());
            params
                .distinguished_name
                .push(rcgen::DnType::OrganizationName, tenant.as_str());
            params
                .extended_key_usages
                .push(rcgen::ExtendedKeyUsagePurpose::ClientAuth);
            params
                .key_usages
                .push(rcgen::KeyUsagePurpose::DigitalSignature);
            let cert = match params.signed_by(&key, &ca, &ca_key) {
                Ok(cert) => cert,
                Err(error) => {
                    eprintln!("error: signing client certificate: {error}");
                    return ExitCode::FAILURE;
                }
            };
            if let Err(error) = private::create_dir(&out_dir) {
                eprintln!("error: writing client certificate material: {error}");
                return ExitCode::FAILURE;
            }
            if let Err(error) = write_new_file(&client_pem, cert.pem().as_bytes(), false) {
                eprintln!("error: writing client certificate material: {error}");
                return ExitCode::FAILURE;
            }
            if let Err(error) =
                write_new_file(&client_key_pem, key.serialize_pem().as_bytes(), true)
            {
                let _ = std::fs::remove_file(&client_pem);
                eprintln!("error: writing client certificate material: {error}");
                return ExitCode::FAILURE;
            }
            println!("API client certificate written to {}", out_dir.display());
            println!("  certificate: {}", client_pem.display());
            println!("  private key: {}", client_key_pem.display());
        }
    }
    ExitCode::SUCCESS
}

/// Refuses the other role's environment variables. clap refuses the other role's
/// flags (they are not declared for it), but a variable only has effect through
/// the arguments that read it, so without this check a manager-only `MINGA_*`
/// variable in a worker's environment would be dropped silently. The names come
/// from the same argument groups the parser uses, so they cannot drift.
fn reject_foreign_role_env(
    is_manager: bool,
    lookup: impl Fn(&str) -> Option<String>,
) -> Result<(), String> {
    let (foreign, role, other) = if is_manager {
        (
            WorkerOnlyArgs::augment_args(clap::Command::new("")),
            "manager",
            "worker",
        )
    } else {
        (
            ManagerOnlyArgs::augment_args(clap::Command::new("")),
            "worker",
            "manager",
        )
    };
    let set: Vec<&str> = foreign
        .get_arguments()
        .filter_map(|arg| arg.get_env()?.to_str())
        .filter(|name| lookup(name).is_some_and(|value| !value.is_empty()))
        .collect();
    if set.is_empty() {
        return Ok(());
    }
    Err(format!(
        "{} {} {other}-only and refused by a {role}; unset {} for this {role} (a shared env file needs one per role)",
        set.join(", "),
        if set.len() == 1 { "is" } else { "are" },
        if set.len() == 1 { "it" } else { "them" },
    ))
}

fn manager_requires_wg_endpoint(
    is_manager: bool,
    joining_cluster: bool,
    has_other_nodes: bool,
) -> bool {
    is_manager && (joining_cluster || has_other_nodes)
}

async fn wait_for_node_shutdown() {
    #[cfg(unix)]
    {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    result = tokio::signal::ctrl_c() => {
                        if let Err(error) = result {
                            tracing::warn!(%error, "failed to receive Ctrl-C");
                        }
                    }
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                tracing::error!(%error, "failed to register SIGTERM handler");
                if let Err(error) = tokio::signal::ctrl_c().await {
                    tracing::warn!(%error, "failed to receive Ctrl-C");
                }
            }
        }
    }
    #[cfg(not(unix))]
    if let Err(error) = tokio::signal::ctrl_c().await {
        tracing::warn!(%error, "failed to receive Ctrl-C");
    }
}

fn read_owner_only_file(path: &std::path::Path, max_bytes: usize) -> Result<Vec<u8>, String> {
    use std::io::Read;

    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    // A FIFO with no writer would block open() forever; non-blocking, it
    // opens at once and the regular-file check below rejects it.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let file = options
        .open(path)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    let metadata = file
        .metadata()
        .map_err(|error| format!("cannot inspect {}: {error}", path.display()))?;
    if !metadata.is_file() {
        return Err(format!("{} is not a regular file", path.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "{} has insecure permissions {mode:o} (expected owner-only)",
                path.display()
            ));
        }
    }
    let mut file = file.take(max_bytes as u64 + 1);
    let mut contents = Vec::new();
    file.read_to_end(&mut contents)
        .map_err(|error| format!("cannot read {}: {error}", path.display()))?;
    if contents.len() > max_bytes {
        return Err(format!("{} exceeds {max_bytes} bytes", path.display()));
    }
    Ok(contents)
}

fn load_join_token_key(
    path: Option<&str>,
) -> Result<Option<Arc<minga_state::join_token::JoinTokenKey>>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    let path = PathBuf::from(path);
    let contents = read_owner_only_file(&path, 32)?;
    minga_state::join_token::JoinTokenKey::from_bytes(&contents)
        .map(Arc::new)
        .map(Some)
        .map_err(|error| format!("invalid join-token key file {}: {error}", path.display()))
}
fn load_nats_credential_issuer(
    operator_jwt_path: Option<&str>,
    account_jwt_path: Option<&str>,
    account_seed_path: Option<&str>,
    tenant_signer_dir: Option<&str>,
) -> Result<Option<Arc<minga_api::nats_credentials::NatsCredentialIssuer>>, String> {
    let configured = [
        operator_jwt_path,
        account_jwt_path,
        account_seed_path,
        tenant_signer_dir,
    ];
    if configured.iter().all(Option::is_none) {
        return Ok(None);
    }
    if configured.iter().any(Option::is_none) {
        return Err(
            "NATS operator JWT, account JWT, account seed, and tenant signer directory must be configured together"
                .to_string(),
        );
    }
    let read_text = |path: &str, limit| -> Result<String, String> {
        let path = PathBuf::from(path);
        let bytes = read_owner_only_file(&path, limit)?;
        String::from_utf8(bytes)
            .map(|text| text.trim().to_string())
            .map_err(|_| format!("{} is not UTF-8", path.display()))
    };
    let operator_jwt = read_text(operator_jwt_path.unwrap(), 64 * 1024)?;
    let account_jwt = read_text(account_jwt_path.unwrap(), 64 * 1024)?;
    let account_seed = read_text(account_seed_path.unwrap(), 256)?;
    let dir = PathBuf::from(tenant_signer_dir.unwrap());
    let metadata = std::fs::metadata(&dir).map_err(|error| {
        format!(
            "cannot inspect NATS signer directory {}: {error}",
            dir.display()
        )
    })?;
    if !metadata.is_dir() {
        return Err(format!("{} is not a directory", dir.display()));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = metadata.permissions().mode() & 0o777;
        if mode & 0o077 != 0 {
            return Err(format!(
                "NATS signer directory {} has insecure permissions {mode:o} (expected owner-only)",
                dir.display()
            ));
        }
    }
    let mut paths = std::fs::read_dir(&dir)
        .map_err(|error| {
            format!(
                "cannot read NATS signer directory {}: {error}",
                dir.display()
            )
        })?
        .map(|entry| {
            entry
                .map(|entry| entry.path())
                .map_err(|error| format!("cannot read NATS signer directory entry: {error}"))
        })
        .collect::<Result<Vec<_>, _>>()?;
    paths.sort();
    let mut signers = Vec::with_capacity(paths.len());
    for path in paths {
        let tenant_id = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| format!("invalid tenant signer filename in {}", dir.display()))?;
        minga_state::types::Tenant::validate_id(tenant_id)
            .map_err(|error| format!("invalid tenant signer filename `{tenant_id}`: {error}"))?;
        let seed = read_text(
            path.to_str()
                .ok_or_else(|| "tenant signer path is not UTF-8".to_string())?,
            256,
        )?;
        signers.push((tenant_id.to_string(), seed));
    }
    minga_api::nats_credentials::NatsCredentialIssuer::new(
        &operator_jwt,
        &account_jwt,
        &account_seed,
        signers,
    )
    .map(Arc::new)
    .map(Some)
}

fn load_node_join_token(path: Option<&str>) -> Result<Option<String>, String> {
    let Some(path) = path else {
        return Ok(None);
    };
    let path = PathBuf::from(path);
    let contents = read_owner_only_file(&path, 16 * 1024)?;
    let token =
        String::from_utf8(contents).map_err(|_| format!("{} is not UTF-8", path.display()))?;
    let token = token.trim().to_owned();
    if token.is_empty() {
        return Err(format!("{} is empty", path.display()));
    }
    Ok(Some(token))
}

/// Runs a node (manager or worker): managers open Raft state, while workers
/// run only the supervisor against their bus assignments.
async fn run_node(args: NodeArgs, is_manager: bool) -> ExitCode {
    if let Err(error) = minga_state::types::Tenant::validate_id(&args.tenant_id) {
        eprintln!("error: invalid tenant ID: {error}");
        return ExitCode::FAILURE;
    }
    if is_manager && args.manager.bind.is_none() {
        eprintln!("error: managers require --bind for the Raft listener");
        return ExitCode::FAILURE;
    }
    if let Err(error) = reject_foreign_role_env(is_manager, |name| std::env::var(name).ok()) {
        eprintln!("error: {error}");
        return ExitCode::FAILURE;
    }
    let join_token_key = if is_manager {
        match load_join_token_key(args.manager.join_token_key_file.as_deref()) {
            Ok(key) => key,
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        None
    };
    let join_token = if is_manager {
        None
    } else {
        match load_node_join_token(args.worker.join_token_file.as_deref()) {
            Ok(token) => token,
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
        }
    };
    let nats_credential_issuer = if is_manager {
        match load_nats_credential_issuer(
            args.manager.nats_operator_jwt.as_deref(),
            args.manager.nats_account_jwt_file.as_deref(),
            args.manager.nats_account_seed_file.as_deref(),
            args.manager.nats_tenant_signer_dir.as_deref(),
        ) {
            Ok(issuer) => issuer,
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        None
    };
    if args.manager.nats_operator_jwt.is_some()
        && (nats_credential_issuer.is_none() || args.manager.nats_sys_credentials_file.is_none())
    {
        eprintln!(
            "error: operator/JWT mode requires scoped signer files and --nats-sys-credentials-file"
        );
        return ExitCode::FAILURE;
    }
    let api_tls_parts = [
        args.manager.api_tls_cert.is_some(),
        args.manager.api_tls_key.is_some(),
        args.manager.api_client_ca.is_some(),
    ];
    let api_tls_count = api_tls_parts.iter().filter(|set| **set).count();
    if api_tls_count != 0 && api_tls_count != api_tls_parts.len() {
        eprintln!("error: --api-tls-cert, --api-tls-key, and --api-client-ca must be set together");
        return ExitCode::FAILURE;
    }
    if is_manager {
        // ADR 0005 §4: refuse an open control plane instead of warning about it.
        if args
            .manager
            .api_token
            .as_deref()
            .is_some_and(|t| t.trim().is_empty())
        {
            eprintln!(
                "error: --api-token / MINGA_API_TOKEN is set but empty; set a non-empty token or unset it"
            );
            return ExitCode::FAILURE;
        }
        let api_bind = args.manager.api_bind.as_deref().unwrap_or("0.0.0.0:2375");
        if args.manager.api_token.is_none() && api_tls_count == 0 && !is_loopback_bind(api_bind) {
            eprintln!(
                "error: the Docker API would listen on {api_bind} with no token and no client TLS, \
                 giving anyone who can reach it unauthenticated default-tenant access. Set \
                 --api-token, configure --api-tls-cert/--api-tls-key/--api-client-ca, or bind \
                 --api-bind to loopback"
            );
            return ExitCode::FAILURE;
        }
    }
    // A CA that verifies lower-trust certificates must not also admit peers:
    // operator/tenant API certs must not be Raft-valid, and worker certs (which
    // chain to the NATS client CA) must not join NATS as a route, where the
    // per-tenant JWT permissions do not apply.
    for (peer_ca, peer_flag, other_ca, other_flag) in [
        (
            &args.manager.raft_tls_ca,
            "--raft-tls-ca",
            &args.manager.api_client_ca,
            "--api-client-ca",
        ),
        (
            &args.manager.nats_cluster_ca,
            "--nats-cluster-ca",
            &args.manager.nats_client_ca,
            "--nats-client-ca",
        ),
    ] {
        let (Some(peer_ca), Some(other_ca)) = (peer_ca.as_deref(), other_ca.as_deref()) else {
            continue;
        };
        match cas_overlap(Path::new(peer_ca), Path::new(other_ca)) {
            Ok(false) => {}
            Ok(true) => {
                eprintln!(
                    "error: {other_flag} must not share a CA with {peer_flag}; use a separate CA for {peer_flag}"
                );
                return ExitCode::FAILURE;
            }
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
        }
    }
    if is_manager && args.manager.join && !args.manager.peers.is_empty() {
        eprintln!("error: --join cannot be combined with --peer; add this manager through the API");
        return ExitCode::FAILURE;
    }

    let cluster_tls_parts = [
        args.manager.nats_cluster_cert.is_some(),
        args.manager.nats_cluster_key.is_some(),
        args.manager.nats_cluster_ca.is_some(),
    ];
    let cluster_tls_count = cluster_tls_parts.iter().filter(|set| **set).count();
    if cluster_tls_count != 0 && cluster_tls_count != cluster_tls_parts.len() {
        eprintln!(
            "error: --nats-cluster-cert, --nats-cluster-key, and --nats-cluster-ca must be set together"
        );
        return ExitCode::FAILURE;
    }
    if !args.manager.nats_cluster_routes.is_empty() && cluster_tls_count != cluster_tls_parts.len()
    {
        eprintln!("error: --nats-cluster-route requires route TLS");
        return ExitCode::FAILURE;
    }
    let cluster = (cluster_tls_count == cluster_tls_parts.len()).then(|| ClusterTls {
        name: "minga".into(),
        cert_file: PathBuf::from(args.manager.nats_cluster_cert.as_deref().unwrap()),
        key_file: PathBuf::from(args.manager.nats_cluster_key.as_deref().unwrap()),
        ca_file: PathBuf::from(args.manager.nats_cluster_ca.as_deref().unwrap()),
        port: args.manager.nats_cluster_port.unwrap_or(6222),
        routes: args.manager.nats_cluster_routes.clone(),
    });
    if args.manager.nats_cluster_port.is_some() && cluster.is_none() {
        eprintln!("error: --nats-cluster-port requires route TLS");
        return ExitCode::FAILURE;
    }
    if let Some(cluster) = &cluster {
        match cert_has_dns_name(&cluster.cert_file, sidecar::ROUTE_NAME) {
            Ok(true) => {}
            Ok(false) => {
                eprintln!(
                    "error: --nats-cluster-cert lacks the SAN {}; peers refuse routes without it. Reissue it with `minga tls issue-node --role manager` from the route CA",
                    sidecar::ROUTE_NAME
                );
                return ExitCode::FAILURE;
            }
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
        }
    }
    let sidecar_configured = args.manager.nats_server_cert.is_some()
        || args.manager.nats_server_key.is_some()
        || args.manager.nats_client_ca.is_some()
        || args.manager.nats_listen_addr.is_some()
        || cluster.is_some()
        || args.manager.nats_cluster_port.is_some();
    let tls_parts = [
        args.manager.nats_server_cert.is_some(),
        args.manager.nats_server_key.is_some(),
        args.manager.nats_client_ca.is_some(),
    ];
    let tls_count = tls_parts.into_iter().filter(|set| *set).count();
    if tls_count != 0 && tls_count != tls_parts.len() {
        eprintln!("error: --nats-server-cert, --nats-server-key, and --nats-client-ca must be set together");
        return ExitCode::FAILURE;
    }
    if sidecar_configured && (!is_manager || args.nats_url.is_some()) {
        eprintln!("error: built-in sidecar TLS, listener, identity, and route flags require a manager without --nats-url");
        return ExitCode::FAILURE;
    }
    // The file store cap is the sidecar's max_file_store and the cap tenant
    // creation is checked against; both move together with this flag (#261).
    let max_file_store_bytes = match sidecar::parse_byte_size(&args.manager.nats_max_file_store) {
        Some(bytes) => bytes,
        // A worker runs no sidecar and its parser refuses the flag, so it has no value (#419).
        None if !is_manager => 0,
        None => {
            eprintln!(
                "error: --nats-max-file-store must be a positive byte size like 8GB or 8589934592, got {:?}",
                args.manager.nats_max_file_store
            );
            return ExitCode::FAILURE;
        }
    };
    if let Some(endpoint) = &args.wg_endpoint {
        if !minga_net::wireguard::validate_endpoint(endpoint) {
            eprintln!("error: invalid --wg-endpoint '{endpoint}' (expected host:port)");
            return ExitCode::FAILURE;
        }
    }
    if args.wg_endpoint.is_none()
        && manager_requires_wg_endpoint(
            is_manager,
            args.manager.join || !args.manager.peers.is_empty(),
            false,
        )
    {
        if args.manager.join {
            eprintln!("error: --join requires --wg-endpoint so peers can reach this manager");
        } else {
            eprintln!("error: --peer is set, which makes this a multi-node cluster; either add --wg-endpoint or remove --peer to run as a single host");
        }
        return ExitCode::FAILURE;
    }
    let supernet = match overlay_supernet(&args.overlay_supernet) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    let peers = if is_manager {
        match parse_peers(&args.manager.peers) {
            Ok(peers) => peers,
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        std::collections::BTreeMap::new()
    };
    let manager_node_ids: Vec<_> = peers.keys().copied().collect();

    tracing::info!(
        node_id = args.node_id,
        bind = ?args.manager.bind,
        data_dir = %args.data_dir,
        peers = ?peers,
        wg_listen = args.common.wg_listen,
        wg_endpoint = ?args.wg_endpoint,
        wg_mtu = args.common.wg_mtu,
        role = if is_manager { "manager" } else { "worker" },
        "starting minga node"
    );

    let state = if is_manager {
        let bind = args
            .manager
            .bind
            .as_deref()
            .expect("manager bind was validated");
        match open_store(
            args.node_id,
            bind,
            &args.data_dir,
            peers,
            &args.manager.raft_tls_ca,
            &args.manager.raft_tls_cert,
            &args.manager.raft_tls_key,
            args.manager.join,
        )
        .await
        {
            Ok(store) => {
                store.set_overlay_supernet(supernet);
                if let Some(root) = &args.tenant_bind_root {
                    store.set_tenant_bind_root(root.clone());
                }
                Some(store)
            }
            Err(error) => {
                eprintln!("error: {error}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        None
    };
    if is_manager && args.wg_endpoint.is_none() {
        let has_other_nodes = match state
            .as_ref()
            .expect("manager StateStore initialized")
            .list_nodes()
            .await
        {
            Ok(nodes) => nodes.iter().any(|node| node.id != args.node_id),
            Err(error) => {
                eprintln!("error: cannot inspect cluster nodes: {error}");
                return ExitCode::FAILURE;
            }
        };
        if manager_requires_wg_endpoint(is_manager, false, has_other_nodes) {
            eprintln!("error: other nodes are registered in this cluster; either add --wg-endpoint or, for a single-host install, remove --peer and restart");
            return ExitCode::FAILURE;
        }
    }
    let keypair = match minga_node::load_or_generate_keypair(&PathBuf::from(&args.data_dir)) {
        Ok(keypair) => keypair,
        Err(error) => {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    };
    let wg_key_path = PathBuf::from(&args.data_dir).join("wg.key");
    let wg_public_key = keypair.public_key;
    drop(keypair.private_key);

    // Announce this node to the cluster and keep the membership lease
    // renewed. Without this the scheduler cannot see the node and every
    // deploy would place zero tasks.
    let mut labels = match parse_labels(&args.labels) {
        Ok(l) => l,
        Err(e) => {
            eprintln!("error: {e}");
            return ExitCode::FAILURE;
        }
    };
    // Reserved: placement sends routed-egress services only to nodes that
    // really run the proxy.
    labels.remove(minga_state::types::EGRESS_PROXY_NODE_LABEL);
    // Read only by Linux networking; parsed everywhere to refuse bad binds.
    #[cfg_attr(not(target_os = "linux"), allow(unused_variables))]
    let egress_port = match args.egress_bind.as_deref() {
        None => None,
        Some(bind) => match port_of(bind) {
            // Port 0 binds a random port that the firewall and the task
            // gateway endpoint would never match.
            Some(0) => {
                eprintln!("error: --egress-bind {bind:?} needs a fixed nonzero port");
                return ExitCode::FAILURE;
            }
            Some(port) => Some(port),
            None => {
                eprintln!("error: --egress-bind {bind:?} has no port");
                return ExitCode::FAILURE;
            }
        },
    };
    // Routed containers reach the proxy on their bridge gateway, which only
    // a wildcard bind covers; a loopback or single-address bind serves
    // host-local agents only.
    let routed_egress = args.egress_bind.as_deref().is_some_and(is_wildcard_bind);
    if let Some(bind) = args.egress_bind.as_deref().filter(|_| !routed_egress) {
        tracing::warn!(
            bind,
            "--egress-bind is not a wildcard address: host-local agents can use the proxy, \
             routed-egress containers are not placed on this node"
        );
    }
    if routed_egress {
        labels.insert(
            minga_state::types::EGRESS_PROXY_NODE_LABEL.to_string(),
            "true".to_string(),
        );
    }
    // Publish every Minga-owned listener with the node lease so ingress
    // admission can reject ports that are unavailable on any cluster node.
    let mut node_tcp_reserved: Vec<(u16, String)> = [
        (args.manager.bind.as_deref(), "Raft"),
        (args.metrics_bind.as_deref(), "metrics"),
        (args.egress_bind.as_deref(), "egress proxy"),
    ]
    .into_iter()
    .filter_map(|(addr, by)| Some((port_of(addr?)?, by.to_string())))
    .collect();
    if is_manager {
        let api_bind = args.manager.api_bind.as_deref().unwrap_or("0.0.0.0:2375");
        if let Some(port) = port_of(api_bind) {
            node_tcp_reserved.push((port, "Docker API".into()));
        }
    }
    if is_manager && args.nats_url.is_none() {
        let sidecar = sidecar::SidecarOptions::default();
        node_tcp_reserved.push((sidecar.client_port, "NATS sidecar".into()));
        node_tcp_reserved.push((sidecar.monitor_port, "NATS sidecar monitor".into()));
        if let Some(cluster) = &cluster {
            node_tcp_reserved.push((cluster.port, "NATS cluster route".into()));
        }
    }
    let mut reserved_ports = vec![
        minga_state::types::ReservedPort {
            port: 53,
            protocol: "tcp".into(),
        },
        minga_state::types::ReservedPort {
            port: 53,
            protocol: "udp".into(),
        },
        minga_state::types::ReservedPort {
            port: args.common.wg_listen,
            protocol: "udp".into(),
        },
    ];
    reserved_ports.extend(node_tcp_reserved.iter().map(|(port, _)| {
        minga_state::types::ReservedPort {
            port: *port,
            protocol: "tcp".into(),
        }
    }));
    let identity = minga_node::NodeIdentity {
        node_id: args.node_id,
        tenant_id: args.tenant_id.clone(),
        address: args.manager.bind.clone().unwrap_or_default(),
        labels,
        capacity: minga_node::host_capacity(),
        role: if is_manager {
            minga_state::types::NodeRole::Manager
        } else {
            minga_state::types::NodeRole::Worker
        },
        reserved_ports,
        wg_public_key: Some(wg_public_key),
        wg_endpoint: args.wg_endpoint.clone(),
        join_token,
    };

    // Create the event bus.
    // - If --nats-url is set: connect to external NATS.
    // - If manager and no --nats-url: spawn nats-server sidecar.
    // - If worker and no --nats-url: error (workers need the manager's NATS URL).
    let _sidecar: Option<NatsSidecar>;
    let system_credentials_path = if is_manager {
        args.manager
            .nats_sys_credentials_file
            .as_deref()
            .map(PathBuf::from)
    } else {
        None
    };
    let bus: Arc<dyn minga_bus::EventBus> = match &args.nats_url {
        Some(url) => {
            _sidecar = None;
            let connection = if is_manager {
                bus::connect_bus(
                    url,
                    args.nats_token.as_deref(),
                    args.manager.nats_replicas.unwrap_or(1).into(),
                    system_credentials_path.as_deref(),
                )
                .await
            } else {
                bus::connect_worker_bus(
                    url,
                    args.nats_token.as_deref(),
                    args.node_id,
                    &args.tenant_id,
                )
                .await
            };
            match connection {
                Ok(bus) => bus,
                Err(error) => {
                    eprintln!("error: cannot connect to NATS at {url}: {error}");
                    return ExitCode::FAILURE;
                }
            }
        }
        None => {
            if !is_manager {
                eprintln!(
                    "error: workers must specify --nats-url (or MINGA_NATS_URL) \
                     to connect to the manager's NATS server"
                );
                return ExitCode::FAILURE;
            }
            if args.manager.nats_replicas.unwrap_or(1) > 1 && cluster.is_none() {
                eprintln!(
                    "error: --nats-replicas {} needs an external cluster or route-TLS sidecars",
                    args.manager.nats_replicas.unwrap_or(1)
                );
                return ExitCode::FAILURE;
            }
            // Manager: spawn the NATS sidecar.
            let jwt_auth = match (
                args.manager.nats_operator_jwt.as_deref(),
                args.manager.nats_resolver_dir.as_deref(),
                args.manager.nats_account_jwt_file.as_deref(),
                args.manager.nats_account_seed_file.as_deref(),
                args.manager.nats_tenant_signer_dir.as_deref(),
                args.manager.nats_sys_credentials_file.as_deref(),
                nats_credential_issuer.as_ref(),
            ) {
                (
                    Some(operator),
                    Some(resolver),
                    Some(account_jwt),
                    Some(account_seed),
                    Some(tenant_dir),
                    Some(sys_creds),
                    Some(issuer),
                ) => Some(NatsJwtAuth {
                    operator_jwt_file: PathBuf::from(operator),
                    resolver_dir: PathBuf::from(resolver),
                    account_jwt_file: PathBuf::from(account_jwt),
                    account_seed_file: PathBuf::from(account_seed),
                    tenant_signer_dir: PathBuf::from(tenant_dir),
                    account_public_key: issuer.account_public_key().to_string(),
                    system_credentials_file: PathBuf::from(sys_creds),
                }),
                (None, None, None, None, None, None, None) => None,
                _ => {
                    eprintln!("error: operator/JWT mode requires all account, scoped signer, resolver, and SYS credential files");
                    return ExitCode::FAILURE;
                }
            };
            if jwt_auth.is_none()
                && args
                    .manager
                    .nats_listen_addr
                    .as_deref()
                    .is_some_and(|addr| !matches!(addr, "127.0.0.1" | "::1" | "localhost"))
            {
                eprintln!(
                    "error: a routable NATS sidecar listener requires operator/JWT credentials"
                );
                return ExitCode::FAILURE;
            }
            let tls = args
                .manager
                .nats_server_cert
                .as_ref()
                .map(|cert| ServerTls {
                    cert_file: PathBuf::from(cert),
                    key_file: PathBuf::from(
                        args.manager
                            .nats_server_key
                            .as_deref()
                            .expect("TLS fields validated"),
                    ),
                    ca_file: PathBuf::from(
                        args.manager
                            .nats_client_ca
                            .as_deref()
                            .expect("TLS fields validated"),
                    ),
                    verify: true,
                    verify_and_map: jwt_auth.is_none(),
                });
            let opts = SidecarOptions {
                jwt_auth,
                data_dir: PathBuf::from(&args.data_dir),
                node_id: args.node_id,
                manager_node_ids,
                client_token: args.nats_token.clone(),
                max_file_store: args.manager.nats_max_file_store.clone(),
                listen_addr: args
                    .manager
                    .nats_listen_addr
                    .clone()
                    .unwrap_or_else(|| "127.0.0.1".to_string()),
                tls,
                cluster: cluster.clone(),
                ..SidecarOptions::default()
            };
            let sidecar = match NatsSidecar::start(&opts).await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: cannot start NATS sidecar: {e}");
                    return ExitCode::FAILURE;
                }
            };
            let url = sidecar.client_url().to_string();
            tracing::info!(url = %url, "NATS sidecar ready");
            let replicas = args.manager.nats_replicas.unwrap_or(1).into();
            let connect = if cluster.is_some() && replicas > 1 {
                bus::connect_bus_with_replica_retry(
                    &url,
                    args.nats_token.as_deref(),
                    replicas,
                    system_credentials_path.as_deref(),
                )
                .await
            } else {
                bus::connect_bus(
                    &url,
                    args.nats_token.as_deref(),
                    if cluster.is_some() { 1 } else { replicas },
                    system_credentials_path.as_deref(),
                )
                .await
            };
            match connect {
                Ok(b) => {
                    _sidecar = Some(sidecar);
                    b
                }
                Err(e) => {
                    eprintln!("error: cannot connect to sidecar NATS at {url}: {e}");
                    return ExitCode::FAILURE;
                }
            }
        }
    };
    if is_manager {
        // The tenant limit tracks the store cap: same flag, same value (#261).
        bus.set_max_file_store(max_file_store_bytes);
        let store = state.as_ref().expect("manager StateStore initialized");
        let tenants = match store.list_tenants().await {
            Ok(tenants) => tenants,
            Err(error) => {
                eprintln!("error: cannot load tenant bus quotas: {error}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(error) = bus::configure_tenants(bus.as_ref(), &tenants).await {
            eprintln!("error: {error}");
            return ExitCode::FAILURE;
        }
    }
    // Shared with the node networking setup (Linux containerd) so task
    // namespaces quarantined at start are published in the node label (#260).
    let quarantine = std::sync::Arc::new(minga_node::QuarantineState::default());
    // The node announces itself only after its bus connection is ready.
    let _membership = match minga_node::NodeMembership::start_with_quarantine(
        bus.clone(),
        identity,
        quarantine.clone(),
    )
    .await
    {
        Ok(membership) => membership,
        Err(error) => {
            eprintln!("error: cannot publish node lease: {error}");
            return ExitCode::FAILURE;
        }
    };
    let api_server = if is_manager {
        let api_bind = args.manager.api_bind.as_deref().unwrap_or("0.0.0.0:2375");
        let api_tls = match (
            args.manager.api_tls_cert.as_deref(),
            args.manager.api_tls_key.as_deref(),
            args.manager.api_client_ca.as_deref(),
        ) {
            (Some(cert), Some(key), Some(client_ca)) => Some(minga_api::server::ApiTlsConfig {
                cert: PathBuf::from(cert),
                key: PathBuf::from(key),
                client_ca: PathBuf::from(client_ca),
            }),
            _ => None,
        };
        match minga_api::ApiServer::start_with_bus_and_auth_and_tls_and_signers(
            state
                .as_ref()
                .expect("manager StateStore initialized")
                .clone(),
            bus.clone(),
            api_bind,
            args.manager.api_token.clone(),
            api_tls,
            join_token_key.clone(),
            nats_credential_issuer.clone(),
        )
        .await
        {
            Ok(server) => {
                tracing::info!(addr = %server.addr(), "Docker Engine API listening");
                Some(server)
            }
            Err(error) => {
                eprintln!("error: cannot start API server: {error}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        None
    };

    let supervisor_progress = minga_telemetry::SupervisorProgress::new();
    let ready = minga_telemetry::ReadyState::new().with_supervisor(supervisor_progress.clone());
    tokio::spawn(probe_readiness(
        state.clone(),
        bus.clone(),
        ready.clone(),
        args.tenant_id.clone(),
        args.node_id,
    ));
    if let Some(bind) = &args.metrics_bind {
        match minga_telemetry::serve(bind, ready).await {
            Ok(addr) => tracing::info!(%addr, "metrics and health endpoints listening"),
            Err(e) => {
                eprintln!("error: cannot bind metrics endpoint {bind}: {e}");
                return ExitCode::FAILURE;
            }
        }
    }

    // Node networking (Linux + real containers only): netns/bridge setup
    // for tasks and DNS service discovery. Mock workloads never join
    // overlay networks, so they need neither.
    #[cfg(target_os = "linux")]
    if args.runtime == "containerd" {
        if let Err(e) = minga_node::netns::preflight_netfilter().await {
            eprintln!("error: this host cannot run task networking: {e}");
            return ExitCode::FAILURE;
        }
    }
    #[cfg(target_os = "linux")]
    let networking: Option<Arc<minga_node::NetworkSetup>> = if args.runtime == "containerd" {
        Some(Arc::new(
            minga_node::NetworkSetup::new(format!("{}/net", args.data_dir))
                .with_quarantine_state(quarantine.clone())
                .with_reserved_tcp_ports(node_tcp_reserved.clone())
                .with_reserved_udp_ports([(args.common.wg_listen, "WireGuard".to_string())])
                .with_egress_proxy_port(
                    egress_port.unwrap_or(minga_node::netns::EGRESS_PROXY_PORT),
                ),
        ))
    } else {
        None
    };

    // Shared by container workloads, agents and the egress proxy.
    let egress_tokens = Arc::new(minga_egress::SandboxTokens::new());
    let egress_budgets = Arc::new(minga_egress::BudgetTracker::new());
    let bind_policy =
        minga_node::BindPolicy::new(args.tenant_id.clone(), args.tenant_bind_root.clone());
    // Construct the container runtime based on --runtime flag.
    let runtime: Arc<dyn minga_node::Runtime> = match args.runtime.as_str() {
        "mock" => {
            tracing::warn!("using MockRuntime: tasks are reported running but no container exists");
            Arc::new(minga_node::MockRuntime::new().with_bind_policy(bind_policy))
        }
        "containerd" => {
            tracing::info!(socket = %args.containerd_socket, "connecting to containerd");
            match minga_node::ContainerdRuntime::connect(&args.containerd_socket).await {
                Ok(rt) => {
                    // Attach the node-local secret store. A task that
                    // declares a secret fails closed if the value is not
                    // provisioned here.
                    let store = minga_node::secrets::SecretStore::new(&args.secret_store);
                    tracing::info!(
                        secret_store = %store.root().display(),
                        "node secret store configured"
                    );
                    #[cfg(target_os = "linux")]
                    let rt = rt.with_networking(
                        networking
                            .clone()
                            .expect("containerd runtime has networking"),
                    );
                    let mut rt = rt
                        .with_bind_policy(bind_policy)
                        .with_volume_dir(format!("{}/volumes", args.data_dir))
                        .with_logs_dir(format!("{}/logs", args.data_dir));
                    if routed_egress {
                        rt = rt
                            .with_egress_tokens(egress_tokens.clone())
                            .with_egress_budgets(egress_budgets.clone());
                    }
                    Arc::new(rt.with_secret_store(store))
                }
                Err(e) => {
                    eprintln!(
                        "error: cannot connect to containerd at {}: {e}",
                        args.containerd_socket
                    );
                    return ExitCode::FAILURE;
                }
            }
        }
        other => {
            eprintln!("error: unknown runtime '{other}' (expected 'mock' or 'containerd')");
            return ExitCode::FAILURE;
        }
    };

    // Construct the agent executor if --sandbox-runtime is set.
    let agent_executor: Option<Arc<dyn minga_node::AgentExecutor>> = match &args.sandbox_runtime {
        Some(rt) => match rt.as_str() {
            "mock" => {
                tracing::info!("using MockAgentExecutor (in-memory, no real sandboxes)");
                Some(Arc::new(minga_node::MockAgentExecutor::new()))
            }
            "wasmtime" => {
                tracing::info!(module_dir = %args.module_dir, "using WasmtimeAgentExecutor");
                match minga_node::WasmtimeAgentExecutor::new(&args.module_dir)
                    .await
                    .and_then(|exec| {
                        exec.with_agent_dir_roots(&args.common.agent_dir_roots, &args.tenant_id)
                    }) {
                    Ok(exec) => Some(Arc::new(
                        exec.with_egress_enabled(args.egress_bind.is_some())
                            .with_egress_tokens(egress_tokens.clone())
                            .with_egress_budgets(egress_budgets.clone()),
                    )),
                    Err(e) => {
                        eprintln!("error: cannot create wasmtime agent executor: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            }
            other => {
                eprintln!(
                    "error: unknown sandbox runtime '{other}' (expected 'mock' or 'wasmtime')"
                );
                return ExitCode::FAILURE;
            }
        },
        None => None,
    };

    // Only a reachable non-loopback proxy port gets the listener firewall.
    #[cfg(target_os = "linux")]
    let restrict_egress_listener = args
        .egress_bind
        .as_deref()
        .is_some_and(|b| !is_loopback_bind(b));
    // A previous run may have left the table behind.
    #[cfg(target_os = "linux")]
    if !restrict_egress_listener {
        minga_node::netns::remove_egress_listener().await;
    }
    // Start the egress proxy if --egress-bind is set.
    let _egress_proxy: Option<minga_egress::EgressProxy> = if let Some(ref bind) = args.egress_bind
    {
        tracing::info!(bind = %bind, upstream = %args.egress_upstream, "starting egress proxy");
        let upstream_auth = match load_upstream_auth(
            &args.secret_store,
            args.egress_credential.as_deref(),
            &args.egress_credential_header,
        ) {
            Ok(a) => a,
            Err(e) => {
                eprintln!("error: cannot load egress credential: {e}");
                return ExitCode::FAILURE;
            }
        };
        let config = minga_egress::EgressProxyConfig {
            upstream_url: args.egress_upstream.clone(),
            timeout: Duration::from_secs(60),
            cache_config: Some(minga_egress::CacheConfig::default()),
            redact_errors: true,
            upstream_auth,
            allowed_route_cidrs: args.egress_allow_cidrs.clone(),
            ..Default::default()
        };
        let proxy =
            minga_egress::EgressProxy::new(config, egress_budgets.clone(), egress_tokens.clone())
                .with_event_bus(bus.clone());
        let mut proxy = match proxy {
            Ok(proxy) => proxy,
            Err(e) => {
                eprintln!("error: cannot configure egress proxy: {e}");
                return ExitCode::FAILURE;
            }
        };
        // Bind first: if the port is taken, no firewall rule may close it
        // to the service that owns it.
        let listener = match tokio::net::TcpListener::bind(bind).await {
            Ok(listener) => listener,
            Err(e) => {
                eprintln!("error: cannot start egress proxy: bind {bind}: {e}");
                return ExitCode::FAILURE;
            }
        };
        #[cfg(target_os = "linux")]
        if restrict_egress_listener {
            let port = egress_port.unwrap_or(minga_node::netns::EGRESS_PROXY_PORT);
            if let Err(e) = minga_node::netns::restrict_egress_listener(port).await {
                eprintln!("error: cannot restrict the egress proxy port to task bridges: {e}");
                return ExitCode::FAILURE;
            }
        }
        match proxy.serve(listener) {
            Ok(addr) => {
                println!("LLM egress proxy listening on http://{addr}");
                Some(proxy)
            }
            Err(e) => {
                #[cfg(target_os = "linux")]
                if restrict_egress_listener {
                    minga_node::netns::remove_egress_listener().await;
                }
                eprintln!("error: cannot start egress proxy: {e}");
                return ExitCode::FAILURE;
            }
        }
    } else {
        None
    };

    // Create the supervisor with optional agent executor.
    #[allow(unused_mut)]
    let supervisor = match &agent_executor {
        Some(exec) => minga_node::Supervisor::with_tenant_agent_executor(
            runtime,
            bus.clone(),
            exec.clone(),
            args.node_id,
            &args.tenant_id,
        ),
        None => minga_node::Supervisor::with_tenant_bus(
            runtime,
            bus.clone(),
            args.node_id,
            &args.tenant_id,
        ),
    }
    .with_progress(supervisor_progress);
    #[cfg(target_os = "linux")]
    let supervisor = match networking {
        Some(setup) => {
            let upstream = minga_node::system_upstream_resolver();
            tracing::info!(upstream = ?upstream, "dns: upstream resolver");
            let net = minga_node::supervisor::SupervisorNetworking::new(setup, upstream);
            supervisor.with_networking(net)
        }
        None => supervisor,
    };
    let interval = Duration::from_secs(args.interval);

    if is_manager {
        let state = state.expect("manager StateStore initialized");
        let scheduler = minga_scheduler::Scheduler::with_bus(state.clone(), bus.clone())
            .with_supernet(supernet);
        tracing::info!(
            node_id = args.node_id,
            "starting manager loops (scheduler + supervisor + node registration)"
        );
        tokio::select! {
            _ = scheduler.run(interval) => {},
            _ = minga_node::run_node_registration(state.clone(), bus.clone(), join_token_key.clone()) => {},
            _ = supervisor.run(interval) => {},
            _ = minga_node::run_wireguard_assignments(
                bus.clone(),
                args.node_id,
                &args.tenant_id,
                wg_key_path.clone(),
                args.common.wg_listen,
                args.common.wg_mtu,
            ) => {},
            _ = wait_for_node_shutdown() => {
                tracing::info!(node_id = args.node_id, "shutting down manager");
            },
        }
    } else {
        tracing::info!(
            node_id = args.node_id,
            "starting worker loop (supervisor only)"
        );
        tokio::select! {
            _ = supervisor.run(interval) => {},
            _ = minga_node::run_wireguard_assignments(
                bus.clone(),
                args.node_id,
                &args.tenant_id,
                wg_key_path,
                args.common.wg_listen,
                args.common.wg_mtu,
            ) => {},
            _ = wait_for_node_shutdown() => {
                tracing::info!(node_id = args.node_id, "shutting down worker");
            },
        }
    }
    if let Some(server) = api_server {
        server.shutdown();
    }
    #[cfg(target_os = "linux")]
    if restrict_egress_listener {
        minga_node::netns::remove_egress_listener().await;
    }

    ExitCode::SUCCESS
}

/// Loads and validates the Compose file, printing warnings and errors to stderr.
fn load(args: &ComposeArgs) -> Option<Loaded> {
    let opts = LoadOptions {
        profiles: args.profiles.clone(),
        ..LoadOptions::from_process_env()
    };
    match minga_compose::load_path(&args.compose_file, &opts) {
        Ok(loaded) => {
            for w in &loaded.warnings {
                eprintln!("warning: {w}");
            }
            Some(loaded)
        }
        Err(errors) => {
            for e in errors.iter() {
                eprintln!("error: {e}");
            }
            eprintln!("{}: {} problem(s) found", args.compose_file, errors.0.len());
            None
        }
    }
}

fn print_plan(loaded: &Loaded) {
    let p = &loaded.project;
    if let Some(name) = &p.name {
        println!("project {name}");
    }
    println!("services in startup order:");
    for name in p.startup_order() {
        let svc = &p.services[name];
        let image = if svc.is_agent() {
            "agent"
        } else {
            svc.image.as_deref().unwrap_or("-")
        };
        let deploy = svc.deploy.clone().unwrap_or_default();
        let scale = match deploy.mode {
            DeployMode::Replicated => format!("{} replica(s)", deploy.replicas.unwrap_or(1)),
            DeployMode::Global => "global".to_string(),
            DeployMode::ReplicatedJob => "replicated job".to_string(),
            DeployMode::GlobalJob => "global job".to_string(),
        };
        let ports: Vec<String> = svc
            .ports
            .iter()
            .map(|port| match port.published {
                Some(published) => format!("{published}->{}/{}", port.target, port.protocol),
                None => format!("{}/{}", port.target, port.protocol),
            })
            .collect();
        let after: Vec<&str> = svc.depends_on.keys().map(String::as_str).collect();
        print!("  {name:<16} {image:<40} {scale}");
        if !ports.is_empty() {
            print!("  ports {}", ports.join(", "));
        }
        if !after.is_empty() {
            print!("  after {}", after.join(", "));
        }
        println!();
    }
    if !p.disabled_services.is_empty() {
        println!("disabled by profiles: {}", p.disabled_services.join(", "));
    }
}

/// Prints the state entities that a deploy would create.
fn print_translated(t: &minga_scheduler::TranslatedStack) {
    println!("services:");
    for svc in &t.services {
        let mode = match svc.mode {
            minga_state::types::ServiceMode::Replicated => {
                format!("{} replica(s)", svc.replicas)
            }
            minga_state::types::ServiceMode::Global => "global".to_string(),
        };
        let constraints = if svc.constraints.is_empty() {
            String::new()
        } else {
            format!("  constraints {}", svc.constraints.join(", "))
        };
        let resources = if svc.resources.cpus > 0.0 || svc.resources.memory_bytes > 0 {
            format!(
                "  resources cpu={} mem={}B",
                svc.resources.cpus, svc.resources.memory_bytes
            )
        } else {
            String::new()
        };
        // Show agent info or container image.
        let workload = if let Some(ref agent) = svc.agent {
            format!("agent:{}", agent.module_ref)
        } else {
            svc.image.clone()
        };
        println!(
            "  {:<24} {:<40} {}{}{}",
            svc.id, workload, mode, constraints, resources
        );
        if let Some(ref agent) = svc.agent {
            let mut details = vec![format!("module={}", agent.module_ref)];
            if let Some(fuel) = agent.fuel_limit {
                details.push(format!("fuel={fuel}"));
            }
            if let Some(budget) = agent.token_budget {
                details.push(format!("tokens={budget}"));
            }
            if let Some(ref url) = agent.egress_url {
                details.push(format!("egress={url}"));
            }
            println!("    agent {}", details.join("  "));
        }
        if !svc.env.is_empty() {
            // Print keys only: values may contain credentials and must not appear in
            // terminal scrollback, CI logs, or shell history captures (issue #195).
            let keys: Vec<&str> = svc.env.keys().map(String::as_str).collect();
            println!("    env {}", keys.join(" "));
        }
        if !svc.ports.is_empty() {
            let ports: Vec<String> = svc
                .ports
                .iter()
                .map(|p| match p.published {
                    Some(pub_) => format!("{pub_}->{}/{}", p.target, p.protocol),
                    None => format!("{}/{}", p.target, p.protocol),
                })
                .collect();
            println!("    ports {}", ports.join(", "));
        }
        if !svc.networks.is_empty() {
            println!("    networks {}", svc.networks.join(", "));
        }
    }
    if !t.networks.is_empty() {
        println!("networks:");
        for net in &t.networks {
            println!("  {:<24} driver={}", net.id, net.driver);
        }
    }
    if !t.volumes.is_empty() {
        println!("volumes:");
        for vol in &t.volumes {
            println!("  {:<24} driver={}", vol.id, vol.driver);
        }
    }
    if !t.secrets.is_empty() {
        println!("secrets:");
        for sec in &t.secrets {
            println!("  {}", sec.id);
        }
    }
    if !t.configs.is_empty() {
        println!("configs:");
        for cfg in &t.configs {
            println!("  {}", cfg.id);
        }
    }
}

// ---------------------------------------------------------------------------
// Network commands
// ---------------------------------------------------------------------------

fn run_net(cmd: NetCommand) -> ExitCode {
    match cmd {
        NetCommand::Create { name, subnet } => {
            let mut mgr = minga_net::OverlayManager::new();
            let result = match &subnet {
                Some(s) => mgr.create_network(&name, &name, s),
                None => mgr.create_network_auto(&name, &name),
            };
            match result {
                Ok(()) => {
                    let net = mgr.get_network(&name).unwrap();
                    println!("network created:");
                    println!("  id:       {}", net.id);
                    println!("  name:     {}", net.name);
                    println!("  subnet:   {}", net.subnet);
                    println!("  usable:   {} hosts", net.subnet.usable_hosts());
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    return ExitCode::FAILURE;
                }
            }
        }
        NetCommand::Inspect { cidr } => match minga_net::Cidr::parse(&cidr) {
            Ok(c) => {
                println!("CIDR: {c}");
                println!("  network:    {}", c.network());
                println!("  broadcast:  {}", c.broadcast());
                println!("  prefix:     /{}", c.prefix_len());
                println!("  total:      {} addresses", c.size());
                println!("  usable:     {} hosts", c.usable_hosts());
                if let Some(first) = c.nth_host(0) {
                    println!("  first host: {first}");
                }
                if let Some(last) = c.nth_host(c.usable_hosts().saturating_sub(1)) {
                    println!("  last host:  {last}");
                }
            }
            Err(e) => {
                eprintln!("error: {e}");
                return ExitCode::FAILURE;
            }
        },
    }
    ExitCode::SUCCESS
}

// ---------------------------------------------------------------------------
// WireGuard commands
// ---------------------------------------------------------------------------

fn run_wg(cmd: WgCommand) -> ExitCode {
    match cmd {
        WgCommand::Keygen => {
            let kp = minga_net::KeyPair::generate();
            println!("private_key: {}", kp.private_key);
            println!("public_key:  {}", kp.public_key);
        }
        WgCommand::Pubkey { private_key } => {
            match minga_net::KeyPair::public_from_private(&private_key) {
                Ok(pub_key) => println!("{pub_key}"),
                Err(e) => {
                    eprintln!("error: {e}");
                    return ExitCode::FAILURE;
                }
            }
        }
        WgCommand::Config {
            private_key,
            listen_port,
            address,
            peers,
        } => {
            let private_key = match private_key {
                Some(k) => k,
                None => minga_net::KeyPair::generate().private_key,
            };
            let mut wg_peers = Vec::new();
            for p in &peers {
                // Format: public_key=endpoint=allowed_ips
                let parts: Vec<&str> = p.split('=').collect();
                if parts.len() < 2 {
                    eprintln!("error: invalid peer format '{p}', expected public_key=endpoint=allowed_ips");
                    return ExitCode::FAILURE;
                }
                let public_key = parts[0].to_string();
                let endpoint = if parts.len() > 1 && !parts[1].is_empty() {
                    Some(parts[1].to_string())
                } else {
                    None
                };
                let allowed_ips: Vec<String> = if parts.len() > 2 {
                    parts[2].split(',').map(String::from).collect()
                } else {
                    vec![format!("{}/32", "0.0.0.0")] // placeholder
                };
                wg_peers.push(minga_net::Peer {
                    public_key,
                    allowed_ips,
                    endpoint,
                    keepalive: 25,
                });
            }
            let config = minga_net::InterfaceConfig {
                private_key,
                listen_port,
                address,
                peers: wg_peers,
            };
            print!("{}", config.to_config_string());
        }
    }
    ExitCode::SUCCESS
}

// ---------------------------------------------------------------------------
// Sandbox commands
// ---------------------------------------------------------------------------

async fn run_sandbox(cmd: SandboxCommand) -> ExitCode {
    use minga_sandbox::SandboxRuntime;

    match cmd {
        SandboxCommand::Info => {
            println!("Available sandbox runtimes:");
            println!("  wasmtime    — WASM execution (cross-platform)");
            #[cfg(target_os = "linux")]
            println!("  firecracker — microVM execution (Linux/KVM)");
            println!("  mock        — in-memory mock (testing)");
        }
        SandboxCommand::Run {
            module,
            input,
            fuel,
            timeout,
        } => {
            // Read the module file.
            let module_bytes = match std::fs::read(&module) {
                Ok(b) => b,
                Err(e) => {
                    eprintln!("error: cannot read module {module}: {e}");
                    return ExitCode::FAILURE;
                }
            };

            // Read input.
            let input_bytes = if let Some(path) = input.strip_prefix('@') {
                match std::fs::read(path) {
                    Ok(b) => b,
                    Err(e) => {
                        eprintln!("error: cannot read input file {path}: {e}");
                        return ExitCode::FAILURE;
                    }
                }
            } else {
                input.into_bytes()
            };

            let spec = minga_sandbox::SandboxSpec {
                module: module_bytes,
                fuel_limit: Some(fuel),
                timeout: Some(std::time::Duration::from_secs(timeout)),
                ..Default::default()
            };

            let runtime = match minga_sandbox::WasmtimeRuntime::new() {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("error: cannot create wasmtime runtime: {e}");
                    return ExitCode::FAILURE;
                }
            };

            let id = match runtime.create(&spec).await {
                Ok(id) => id,
                Err(e) => {
                    eprintln!("error: cannot create sandbox: {e}");
                    return ExitCode::FAILURE;
                }
            };

            println!("sandbox created: {id}");

            match runtime.run(&id, &input_bytes).await {
                Ok(result) => {
                    println!("exit code:   {}", result.exit_code);
                    println!("fuel used:   {}", result.fuel_consumed);
                    println!("duration:    {:?}", result.duration);
                    if !result.stdout.is_empty() {
                        println!("stdout:      {}", result.stdout);
                    }
                    if !result.stderr.is_empty() {
                        println!("stderr:      {}", result.stderr);
                    }
                    let _ = runtime.destroy(&id).await;
                    if result.exit_code != 0 {
                        return ExitCode::FAILURE;
                    }
                }
                Err(e) => {
                    eprintln!("error: sandbox run failed: {e}");
                    let _ = runtime.destroy(&id).await;
                    return ExitCode::FAILURE;
                }
            }
        }
    }
    ExitCode::SUCCESS
}

// ---------------------------------------------------------------------------
// Egress proxy command
// ---------------------------------------------------------------------------

async fn run_egress(args: EgressArgs) -> ExitCode {
    use std::sync::Arc;
    use std::time::Duration;

    tracing::info!(
        bind = %args.bind,
        upstream = %args.upstream,
        "starting LLM egress proxy"
    );

    let budgets = Arc::new(minga_egress::BudgetTracker::new());

    // Register a default workload budget.
    budgets.register(
        "default",
        minga_egress::Budget::new(args.default_budget, Duration::from_secs(args.budget_window)),
    );

    let upstream_auth = match load_upstream_auth(
        &args.secret_store,
        args.credential.as_deref(),
        &args.credential_header,
    ) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: cannot load upstream credential: {e}");
            return ExitCode::FAILURE;
        }
    };
    let config = minga_egress::EgressProxyConfig {
        upstream_url: args.upstream.clone(),
        timeout: Duration::from_secs(60),
        cache_config: if args.no_cache {
            None
        } else {
            Some(minga_egress::CacheConfig::default())
        },
        redact_errors: true,
        upstream_auth,
        ..Default::default()
    };

    // No agent executor here to mint tokens, so mint one for "default".
    let tokens = Arc::new(minga_egress::SandboxTokens::new());
    let default_token = tokens.issue_standalone("default");
    let mut proxy = minga_egress::EgressProxy::new(config, budgets, tokens);

    let addr = match proxy.start(&args.bind).await {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: cannot start egress proxy: {e}");
            return ExitCode::FAILURE;
        }
    };

    println!("LLM egress proxy listening on http://{addr}");
    println!("  upstream:  {}", args.upstream);
    println!("  health:    http://{addr}/health");
    println!("  proxy:     http://{addr}/v1/chat/completions");
    println!(
        "  identity:  send X-Minga-Sandbox-Token: {}",
        default_token.as_str()
    );

    // Wait forever (until SIGINT).
    tokio::signal::ctrl_c().await.ok();
    tracing::info!("shutting down egress proxy");
    proxy.shutdown();

    ExitCode::SUCCESS
}

// ---------------------------------------------------------------------------
// Agent commands
// ---------------------------------------------------------------------------

async fn run_agent(cmd: AgentCommand) -> ExitCode {
    match cmd {
        AgentCommand::Ls { nats_url } => {
            let Some(url) = nats_url else {
                eprintln!("error: --nats-url (or MINGA_NATS_URL) is required to list agent tasks");
                return ExitCode::FAILURE;
            };

            let bus = match bus::connect_bus(&url, None, 1, None).await {
                Ok(b) => {
                    let bus: Arc<dyn minga_bus::EventBus> = b;
                    bus
                }
                Err(e) => {
                    eprintln!("error: cannot connect to NATS at {url}: {e}");
                    return ExitCode::FAILURE;
                }
            };

            // Take a snapshot of the status bucket. A watch would only report
            // tasks that change *after* the command starts, so an `ls` that
            // shows nothing would be the common case.
            let statuses = match bus.list_status().await {
                Ok(s) => s,
                Err(e) => {
                    eprintln!("error: cannot read status: {e}");
                    return ExitCode::FAILURE;
                }
            };

            let mut reports: Vec<minga_bus::TaskStatusReport> = statuses
                .iter()
                .filter(|(key, _)| key.starts_with("node.") && key.contains(".task."))
                .filter_map(|(_, bytes)| minga_bus::TaskStatusReport::from_bytes(bytes).ok())
                // Agent tasks run in a sandbox and report no container_id.
                .filter(|report| report.container_id.is_none())
                .collect();

            if reports.is_empty() {
                println!("no agent tasks found");
                return ExitCode::SUCCESS;
            }

            reports.sort_by(|a, b| a.task_id.cmp(&b.task_id));

            println!("{:<40} {:<12} {:<8} AGE", "TASK ID", "STATE", "NODE");
            println!("{}", "-".repeat(70));

            let now_ms = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;

            for report in reports {
                // Guard against clock skew: observed_at may be in the future.
                let age_secs = now_ms.saturating_sub(report.observed_at) / 1000;
                println!(
                    "{:<40} {:<12} {:<8} {}s",
                    report.task_id,
                    format!("{:?}", report.state),
                    report.node_id,
                    age_secs,
                );
            }
        }
    }
    ExitCode::SUCCESS
}

// ---------------------------------------------------------------------------
// Logs command
// ---------------------------------------------------------------------------

async fn run_logs(task_id: &str, follow: bool, tail: usize, nats_url: Option<&str>) -> ExitCode {
    let Some(url) = nats_url else {
        eprintln!("error: --nats-url (or MINGA_NATS_URL) is required to stream logs");
        return ExitCode::FAILURE;
    };

    let bus = match bus::connect_bus(url, None, 1, None).await {
        Ok(b) => {
            let bus: Arc<dyn minga_bus::EventBus> = b;
            bus
        }
        Err(e) => {
            eprintln!("error: cannot connect to NATS at {url}: {e}");
            return ExitCode::FAILURE;
        }
    };

    use futures::StreamExt;

    // Print the retained backlog first (the last `tail` entries), then — when
    // following — stream new entries as they arrive.
    match bus.log_history(task_id, tail).await {
        Ok(history) => {
            for entry in history {
                print_log_entry(&entry);
            }
        }
        Err(e) => {
            eprintln!("error: cannot read log history for {task_id}: {e}");
            return ExitCode::FAILURE;
        }
    }

    if !follow {
        return ExitCode::SUCCESS;
    }

    let mut log_stream = match bus.subscribe_logs(task_id).await {
        Ok(s) => s,
        Err(e) => {
            eprintln!("error: cannot subscribe to logs for {task_id}: {e}");
            return ExitCode::FAILURE;
        }
    };

    loop {
        tokio::select! {
            entry = log_stream.next() => {
                match entry {
                    Some(entry) => print_log_entry(&entry),
                    None => break,
                }
            }
            _ = tokio::signal::ctrl_c() => break,
        }
    }

    ExitCode::SUCCESS
}

/// Writes one log entry to stdout or stderr, preserving the original stream.
fn print_log_entry(entry: &minga_bus::LogEntry) {
    use std::io::Write;

    let data = String::from_utf8_lossy(&entry.data);
    if entry.stream == minga_bus::LogStream::Stderr {
        eprint!("{data}");
        let _ = std::io::stderr().flush();
    } else {
        print!("{data}");
        let _ = std::io::stdout().flush();
    }
}

async fn run_image(cmd: ImageCommand) -> ExitCode {
    match cmd {
        ImageCommand::Pull {
            image_ref,
            containerd_socket,
        } => {
            // The same path as a task's auto-pull: short refs normalized, the
            // Docker credentials honoured, containerd unpacks.
            let image_ref = minga_node::containerd::image::normalize_ref(&image_ref);
            eprintln!("pulling {image_ref} into containerd namespace minga …");
            let client =
                match minga_node::containerd::ContainerdClient::connect(containerd_socket).await {
                    Ok(client) => client,
                    Err(e) => {
                        eprintln!("error: {e}");
                        return ExitCode::FAILURE;
                    }
                };
            match minga_node::containerd::pull_image(
                &client,
                &image_ref,
                minga_node::containerd::DEFAULT_SNAPSHOTTER,
            )
            .await
            {
                Ok(()) => {
                    // Mark the image as preloaded, so `image prune` keeps it
                    // on an air-gapped node unless `--all` is given.
                    let mut client = client;
                    if let Err(e) = client
                        .update_image_labels(
                            &image_ref,
                            std::collections::HashMap::from([(
                                minga_node::containerd::prune::PRELOADED_LABEL.to_string(),
                                "true".to_string(),
                            )]),
                        )
                        .await
                    {
                        eprintln!("warning: pulled, but cannot label as preloaded: {e}");
                    }
                    eprintln!("done");
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    ExitCode::FAILURE
                }
            }
        }
        ImageCommand::Prune {
            all,
            yes,
            containerd_socket,
        } => {
            // Protected references (service specs, task images) arrive on
            // stdin, one per line, so they never appear in a process listing.
            let mut protected = Vec::new();
            let mut line = String::new();
            use std::io::Read as _;
            if let Err(e) = std::io::stdin().lock().read_to_string(&mut line) {
                eprintln!("error: cannot read protected image list from stdin: {e}");
                return ExitCode::FAILURE;
            }
            for raw in line.lines() {
                let raw = raw.trim();
                if !raw.is_empty() {
                    protected.push(raw.to_string());
                }
            }
            let mut client =
                match minga_node::containerd::ContainerdClient::connect(containerd_socket).await {
                    Ok(client) => client,
                    Err(e) => {
                        eprintln!("error: {e}");
                        return ExitCode::FAILURE;
                    }
                };
            let options = minga_node::containerd::prune::PruneOptions {
                remove: yes,
                include_preloaded: all,
                protected: &protected,
                snapshotter: minga_node::containerd::DEFAULT_SNAPSHOTTER,
            };
            match minga_node::containerd::prune::prune(&mut client, &options).await {
                Ok(report) => {
                    let what = if yes { "removed" } else { "would remove" };
                    for name in report.removals() {
                        println!("{name}");
                    }
                    let kept = report.entries.len() - report.removals().len();
                    eprintln!(
                        "{}: {} image(s), kept {kept} (in use or preloaded)",
                        what,
                        report.removals().len()
                    );
                    if !yes {
                        eprintln!(
                            "dry run: nothing was removed; pass --yes to remove these images"
                        );
                    }
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("error: {e}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}

/// The absolute directory relative bind-mount sources resolve against: the
/// compose file's directory, which for a bare file name (the default
/// `compose.yaml`) is the current directory. `None` if it cannot be resolved;
/// the API then refuses any relative source instead of letting the node guess.
fn project_dir(compose_file: &str) -> Option<std::path::PathBuf> {
    let dir = match std::path::Path::new(compose_file).parent() {
        Some(parent) if !parent.as_os_str().is_empty() => parent,
        _ => std::path::Path::new("."),
    };
    dir.canonicalize().ok()
}

/// Whether two CA PEM files overlap: byte-identical, sharing a certificate,
/// or one holding a certificate issued by one in the other (a root and its
/// intermediate). Issuance is proven by the child's signature verifying with
/// the parent's key, so unrelated roots with the same default subject (as
/// `minga tls init-ca` makes) do not overlap. Missing files are left to the
/// loaders. Only direct issuance is visible here; a deeper chain (an
/// intermediate in neither file) is covered by route authorization on
/// `sidecar::ROUTE_NAME`.
fn cas_overlap(a: &Path, b: &Path) -> Result<bool, String> {
    use x509_parser::certificate::X509Certificate;

    fn parse_all(certs: &[Vec<u8>]) -> Vec<X509Certificate<'_>> {
        certs
            .iter()
            .filter_map(|der| x509_parser::parse_x509_certificate(der).ok())
            .map(|(_, cert)| cert)
            .collect()
    }
    fn issued_by(children: &[X509Certificate<'_>], parents: &[X509Certificate<'_>]) -> bool {
        children.iter().any(|child| {
            parents
                .iter()
                .any(|parent| child.verify_signature(Some(parent.public_key())).is_ok())
        })
    }

    if !a.exists() || !b.exists() {
        return Ok(false);
    }
    let read = |path: &Path| {
        std::fs::read(path).map_err(|error| format!("cannot read CA {}: {error}", path.display()))
    };
    let (a_pem, b_pem) = (read(a)?, read(b)?);
    let (a_certs, b_certs) = (pem_certificates(&a_pem), pem_certificates(&b_pem));
    let (a_names, b_names) = (parse_all(&a_certs), parse_all(&b_certs));
    Ok(a_pem == b_pem
        || b_certs.iter().any(|cert| a_certs.contains(cert))
        || issued_by(&a_names, &b_names)
        || issued_by(&b_names, &a_names))
}

/// Whether the first certificate in the PEM file at `path` carries `name` as
/// a DNS SAN.
fn cert_has_dns_name(path: &Path, name: &str) -> Result<bool, String> {
    let pem = std::fs::read(path)
        .map_err(|error| format!("cannot read certificate {}: {error}", path.display()))?;
    let Some(der) = pem_certificates(&pem).into_iter().next() else {
        return Err(format!("no certificate in {}", path.display()));
    };
    let (_, cert) = x509_parser::parse_x509_certificate(&der)
        .map_err(|error| format!("cannot parse certificate {}: {error}", path.display()))?;
    Ok(cert
        .subject_alternative_name()
        .ok()
        .flatten()
        .is_some_and(|san| {
            san.value.general_names.iter().any(|general| {
            matches!(general, x509_parser::extensions::GeneralName::DNSName(dns) if *dns == name)
        })
        }))
}

/// Whether a `host:port` bind address only listens on loopback. Unparsable
/// addresses count as not loopback, so the caller warns rather than stays quiet.
fn is_loopback_bind(addr: &str) -> bool {
    let host = match addr.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or(""),
        None => addr.rsplit_once(':').map_or(addr, |(h, _)| h),
    };
    host.eq_ignore_ascii_case("localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Whether a `host:port` bind address listens on every address (`0.0.0.0`
/// or `[::]`), so task bridge gateways reach it.
fn is_wildcard_bind(addr: &str) -> bool {
    let host = match addr.strip_prefix('[') {
        Some(rest) => rest.split(']').next().unwrap_or(""),
        None => addr.rsplit_once(':').map_or(addr, |(h, _)| h),
    };
    host.parse::<std::net::IpAddr>()
        .is_ok_and(|ip| ip.is_unspecified())
}

/// The port of a `host:port` bind address (`[::1]:7001` included).
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
fn port_of(addr: &str) -> Option<u16> {
    addr.rsplit_once(':')?.1.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::{
        cas_overlap, cert_has_dns_name, is_loopback_bind, is_wildcard_bind,
        manager_requires_wg_endpoint, node_certificate_names, port_of, project_dir,
        reject_foreign_role_env, run_migrate_v1, run_node, run_tls, Cli, Command, ManagerOnlyArgs,
        MigrateV1Args, NodeCertificateRole, TlsCommand,
    };
    use clap::{Args as _, Parser};
    use std::os::unix::fs::PermissionsExt;
    use std::process::ExitCode;
    use tempfile::tempdir;

    #[test]
    fn owner_only_reader_rejects_a_fifo_without_blocking() {
        use std::os::unix::ffi::OsStrExt;
        let dir = tempdir().unwrap();
        let path = dir.path().join("credentials");
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: c_path is a valid NUL-terminated path for the call's duration.
        assert_eq!(unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) }, 0);

        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = sender.send(super::read_owner_only_file(&path, 1024));
        });
        let result = receiver
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("opening a FIFO with no writer blocked");
        assert!(result.unwrap_err().contains("not a regular file"));
    }

    #[test]
    fn tls_init_join_key_creates_a_private_key_and_refuses_overwrite() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("join.key");

        assert_eq!(
            run_tls(TlsCommand::InitJoinKey {
                out: path.display().to_string(),
            }),
            ExitCode::SUCCESS
        );
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.len(), 32);
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            run_tls(TlsCommand::InitJoinKey {
                out: path.display().to_string(),
            }),
            ExitCode::FAILURE
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[test]
    fn worker_accepts_repeatable_agent_directory_roots() {
        let cli = Cli::try_parse_from([
            "minga",
            "worker",
            "--node-id",
            "7",
            "--runtime",
            "mock",
            "--agent-dir-root",
            "/srv/agents",
            "--agent-dir-root",
            "/mnt/datasets",
        ])
        .unwrap();
        let Command::Worker(args) = cli.command else {
            panic!("expected worker command");
        };
        assert_eq!(
            args.common.agent_dir_roots,
            [
                std::path::PathBuf::from("/srv/agents"),
                std::path::PathBuf::from("/mnt/datasets"),
            ]
        );
    }
    #[test]
    fn both_roles_take_an_absolute_tenant_bind_root() {
        for role in ["manager", "worker"] {
            let parse = |dir: &str| {
                Cli::try_parse_from([
                    "minga",
                    role,
                    "--node-id",
                    "7",
                    "--runtime",
                    "mock",
                    "--tenant-bind-root",
                    dir,
                ])
            };
            let common = match parse("/srv/binds").unwrap().command {
                Command::Manager(args) => args.common,
                Command::Worker(args) => args.common,
                _ => panic!("expected a node command"),
            };
            assert_eq!(common.tenant_bind_root, Some("/srv/binds".into()));
            for relative in ["binds", "./binds", ""] {
                assert!(parse(relative).is_err(), "{role} {relative:?}");
            }
        }
    }
    #[test]
    fn managers_require_wireguard_endpoint_when_joining_or_multi_node() {
        assert!(manager_requires_wg_endpoint(true, true, false));
        assert!(manager_requires_wg_endpoint(true, false, true));
        assert!(!manager_requires_wg_endpoint(true, false, false));
        assert!(!manager_requires_wg_endpoint(false, true, true));
    }

    #[test]
    fn wireguard_node_options_parse() {
        let cli = Cli::try_parse_from([
            "minga",
            "worker",
            "--node-id",
            "7",
            "--runtime",
            "mock",
            "--wg-listen",
            "51821",
            "--wg-endpoint",
            "edge.example:51821",
            "--wg-mtu",
            "1280",
        ])
        .unwrap();
        let Command::Worker(args) = cli.command else {
            panic!("expected worker command");
        };
        assert_eq!(args.common.wg_listen, 51821);
        assert_eq!(
            args.common.wg_endpoint.as_deref(),
            Some("edge.example:51821")
        );
        assert_eq!(args.common.wg_mtu, 1280);
    }
    #[test]
    fn net_create_rejects_per_network_wg_port() {
        assert!(
            Cli::try_parse_from(["minga", "net", "create", "frontend", "--wg-port", "52000",])
                .is_err()
        );
    }
    /// Flags only a manager takes: every one is refused on a worker by the parser
    /// (there is no per-flag list to keep in step with the struct).
    const MANAGER_ONLY_FLAGS: [(&str, &str); 29] = [
        ("--bind", "127.0.0.1:7001"),
        ("--peer", "2=127.0.0.1:7002"),
        ("--join", ""),
        ("--raft-tls-ca", "x"),
        ("--raft-tls-cert", "x"),
        ("--raft-tls-key", "x"),
        ("--api-tls-cert", "x"),
        ("--api-tls-key", "x"),
        ("--api-client-ca", "x"),
        ("--nats-server-cert", "x"),
        ("--nats-server-key", "x"),
        ("--nats-client-ca", "x"),
        ("--nats-listen-addr", "x"),
        ("--nats-cluster-route", "x"),
        ("--nats-cluster-cert", "x"),
        ("--nats-cluster-key", "x"),
        ("--nats-cluster-ca", "x"),
        ("--nats-cluster-port", "6222"),
        ("--nats-replicas", "3"),
        ("--nats-max-file-store", "16GB"),
        ("--api-bind", "127.0.0.1:2375"),
        ("--api-token", "x"),
        ("--join-token-key-file", "x"),
        ("--nats-operator-jwt", "x"),
        ("--nats-resolver-dir", "x"),
        ("--nats-account-jwt-file", "x"),
        ("--nats-account-seed-file", "x"),
        ("--nats-tenant-signer-dir", "x"),
        ("--nats-sys-credentials-file", "x"),
    ];

    #[test]
    fn worker_refuses_every_manager_only_flag_by_name() {
        for (flag, value) in MANAGER_ONLY_FLAGS {
            let mut argv = vec![
                "minga",
                "worker",
                "--node-id",
                "7",
                "--runtime",
                "mock",
                flag,
            ];
            if !value.is_empty() {
                argv.push(value);
            }
            let error = Cli::try_parse_from(argv).err().unwrap_or_else(|| {
                panic!("a worker accepted the manager-only flag {flag}");
            });
            assert!(error.to_string().contains(flag), "{flag}: {error}");
        }
    }

    #[test]
    fn manager_only_flag_table_matches_the_manager_parser() {
        // Fails when a manager flag is added without being listed above.
        let manager = ManagerOnlyArgs::augment_args(clap::Command::new(""));
        let declared: std::collections::BTreeSet<String> = manager
            .get_arguments()
            .map(|arg| format!("--{}", arg.get_long().unwrap()))
            .collect();
        let listed: std::collections::BTreeSet<String> = MANAGER_ONLY_FLAGS
            .iter()
            .map(|(flag, _)| flag.to_string())
            .collect();
        assert_eq!(declared, listed);
    }

    #[test]
    fn worker_help_lists_no_manager_only_flag() {
        let mut command = <Cli as clap::CommandFactory>::command();
        let help = command
            .find_subcommand_mut("worker")
            .unwrap()
            .render_long_help()
            .to_string();
        for (flag, _) in MANAGER_ONLY_FLAGS {
            assert!(
                !help.contains(&format!("{flag} ")) && !help.contains(&format!("{flag}\n")),
                "{flag} in worker --help"
            );
        }
        assert!(help.contains("--join-token-file"));
    }

    #[test]
    fn manager_refuses_the_worker_only_join_token_file_flag() {
        let error = Cli::try_parse_from([
            "minga",
            "manager",
            "--node-id",
            "1",
            "--runtime",
            "mock",
            "--join-token-file",
            "x",
        ])
        .err()
        .expect("a manager accepted --join-token-file");
        assert!(error.to_string().contains("--join-token-file"), "{error}");
    }

    #[test]
    fn worker_refuses_manager_only_env_vars_naming_each() {
        let set = |name: &str| {
            matches!(
                name,
                "MINGA_NATS_ACCOUNT_SEED_FILE" | "MINGA_NATS_RESOLVER_DIR" | "MINGA_BIND"
            )
            .then(|| "/x".to_string())
        };
        let error = reject_foreign_role_env(false, set).unwrap_err();
        for name in [
            "MINGA_NATS_ACCOUNT_SEED_FILE",
            "MINGA_NATS_RESOLVER_DIR",
            "MINGA_BIND",
        ] {
            assert!(error.contains(name), "{name} missing from: {error}");
        }
    }

    #[test]
    fn worker_ignores_empty_manager_only_env_vars_and_shared_ones() {
        // An empty assignment in a shared env file is unset; MINGA_NATS_URL is shared.
        let set = |name: &str| match name {
            "MINGA_API_TOKEN" => Some(String::new()),
            "MINGA_NATS_URL" => Some("nats://x:4222".to_string()),
            _ => None,
        };
        assert!(reject_foreign_role_env(false, set).is_ok());
    }

    #[test]
    fn manager_refuses_the_worker_only_join_token_env_var() {
        let set = |name: &str| (name == "MINGA_NODE_JOIN_TOKEN_FILE").then(|| "/x".to_string());
        let error = reject_foreign_role_env(true, set).unwrap_err();
        assert!(error.contains("MINGA_NODE_JOIN_TOKEN_FILE"), "{error}");
    }

    #[test]
    fn node_without_runtime_is_a_usage_error_not_the_mock_runtime() {
        for role in ["manager", "worker"] {
            let error = Cli::try_parse_from(["minga", role, "--node-id", "1"])
                .err()
                .expect("a node started without --runtime");
            assert!(error.to_string().contains("--runtime"), "{role}: {error}");
        }
    }

    /// The shipped unit's `ExecStart`, with the environment file's variables
    /// substituted the way systemd does (an unset variable expands to nothing)
    /// and `$MINGA_EXTRA_ARGS` split on whitespace.
    fn shipped_unit_command_line(env: &[(&str, &str)]) -> Vec<String> {
        let unit = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../scripts/minga.service"
        ))
        .unwrap();
        let exec = unit
            .lines()
            .skip_while(|line| !line.starts_with("ExecStart="))
            .scan(true, |more, line| {
                let wanted = *more;
                *more = line.ends_with('\\');
                wanted.then(|| line.trim_end_matches('\\').trim().to_string())
            })
            .collect::<Vec<_>>()
            .join(" ");
        let mut line = exec.trim_start_matches("ExecStart=").to_string();
        for (name, value) in env {
            line = line
                .replace(&format!("${{{name}}}"), value)
                .replace(&format!("${name}"), value);
        }
        assert!(
            !line.contains('$'),
            "unit uses a variable the test does not set: {line}"
        );
        line.split_whitespace()
            .skip(1)
            .map(str::to_string)
            .collect()
    }

    #[test]
    fn shipped_unit_starts_a_worker_when_the_role_is_worker() {
        let argv = shipped_unit_command_line(&[
            ("MINGA_ROLE", "worker"),
            ("MINGA_NODE_ID", "7"),
            ("MINGA_EXTRA_ARGS", "--nats-url tls://nats.internal:4222"),
        ]);
        let cli = Cli::try_parse_from(std::iter::once("minga".to_string()).chain(argv))
            .expect("the unit's worker command line must parse");
        let Command::Worker(args) = cli.command else {
            panic!("expected worker command");
        };
        assert_eq!(args.common.runtime, "containerd");
    }

    #[test]
    fn shipped_unit_starts_a_manager_when_the_role_is_manager() {
        // MINGA_BIND reaches the manager through the environment, not the unit.
        let argv = shipped_unit_command_line(&[
            ("MINGA_ROLE", "manager"),
            ("MINGA_NODE_ID", "1"),
            ("MINGA_EXTRA_ARGS", "--bind 127.0.0.1:7001"),
        ]);
        let cli = Cli::try_parse_from(std::iter::once("minga".to_string()).chain(argv)).unwrap();
        assert!(matches!(cli.command, Command::Manager(_)));
    }

    #[tokio::test]
    async fn node_with_the_mock_runtime_named_still_starts_checks() {
        // `mock` stays available when named; the manager-only gate still applies.
        let cli = Cli::try_parse_from(["minga", "manager", "--node-id", "1", "--runtime", "mock"])
            .unwrap();
        let Command::Manager(args) = cli.command else {
            panic!("expected manager command");
        };
        assert_eq!(
            run_node((*args).into(), true).await,
            std::process::ExitCode::FAILURE
        );
    }
    #[tokio::test]
    async fn manager_rejects_route_port_without_route_tls() {
        let cli = Cli::try_parse_from([
            "minga",
            "manager",
            "--node-id",
            "1",
            "--runtime",
            "mock",
            "--bind",
            "127.0.0.1:7001",
            "--api-bind",
            "127.0.0.1:2375",
            "--nats-cluster-port",
            "6223",
        ])
        .unwrap();
        let Command::Manager(args) = cli.command else {
            panic!("expected manager command");
        };
        assert_eq!(
            run_node((*args).into(), true).await,
            std::process::ExitCode::FAILURE
        );
    }

    /// Runs a manager command line that must be refused at startup.
    async fn manager_is_refused(argv: &[&str]) {
        let cli = Cli::try_parse_from(argv).unwrap();
        let Command::Manager(args) = cli.command else {
            panic!("expected manager command");
        };
        let code = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            run_node((*args).into(), true),
        )
        .await
        .expect("startup must be refused, not run");
        assert_eq!(code, std::process::ExitCode::FAILURE);
    }

    #[test]
    fn only_manager_certificates_carry_the_route_name() {
        let dir = tempdir().unwrap();
        let cert = |role, file: &str| {
            let key = rcgen::KeyPair::generate().unwrap();
            let params = rcgen::CertificateParams::new(node_certificate_names(1, role)).unwrap();
            let path = dir.path().join(file);
            std::fs::write(&path, params.self_signed(&key).unwrap().pem()).unwrap();
            path
        };
        let manager = cert(NodeCertificateRole::Manager, "manager.pem");
        let worker = cert(NodeCertificateRole::Worker, "worker.pem");
        let route = crate::sidecar::ROUTE_NAME;
        assert!(cert_has_dns_name(&manager, route).unwrap());
        assert!(!cert_has_dns_name(&worker, route).unwrap());
        assert!(cert_has_dns_name(&dir.path().join("missing.pem"), route).is_err());
    }

    #[tokio::test]
    async fn manager_refuses_tokenless_api_beyond_loopback() {
        // The default API bind is 0.0.0.0:2375.
        manager_is_refused(&[
            "minga",
            "manager",
            "--node-id",
            "1",
            "--runtime",
            "mock",
            "--bind",
            "127.0.0.1:7001",
        ])
        .await;
    }

    #[tokio::test]
    async fn plaintext_raft_beyond_loopback_is_refused() {
        let dir = tempdir().unwrap();
        let data_dir = dir.path().to_str().unwrap();
        let err = super::open_store(
            1,
            "10.0.0.1:7001",
            data_dir,
            Default::default(),
            &None,
            &None,
            &None,
            false,
        )
        .await
        .err()
        .expect("plaintext Raft on a routable address must be refused");
        assert!(err.contains("--raft-tls-ca"), "{err}");
    }

    #[tokio::test]
    async fn manager_refuses_an_empty_api_token() {
        manager_is_refused(&[
            "minga",
            "manager",
            "--node-id",
            "1",
            "--runtime",
            "mock",
            "--bind",
            "127.0.0.1:7001",
            "--api-bind",
            "127.0.0.1:2375",
            "--api-token",
            "",
        ])
        .await;
    }
    #[test]
    fn manager_api_flags_parse() {
        let cli = Cli::try_parse_from([
            "minga",
            "manager",
            "--node-id",
            "1",
            "--runtime",
            "mock",
            "--bind",
            "127.0.0.1:7001",
            "--api-bind",
            "127.0.0.1:2375",
            "--api-token",
            "secret",
        ])
        .unwrap();
        let Command::Manager(args) = cli.command else {
            panic!("expected manager command");
        };
        assert_eq!(args.manager.api_bind.as_deref(), Some("127.0.0.1:2375"));
        assert_eq!(args.manager.api_token.as_deref(), Some("secret"));
    }

    #[test]
    fn manager_certificate_names_cover_local_sidecar_tls_without_expanding_worker_identity() {
        assert_eq!(
            node_certificate_names(1, NodeCertificateRole::Manager),
            [
                "minga-node",
                "minga-manager-1",
                "localhost",
                crate::sidecar::ROUTE_NAME
            ]
        );
        assert_eq!(
            node_certificate_names(2, NodeCertificateRole::Worker),
            ["minga-node", "minga-worker-2"]
        );
    }

    #[test]
    fn api_command_parses_as_retired_command() {
        let cli = Cli::try_parse_from(["minga", "api"]).unwrap();
        assert!(matches!(cli.command, Command::Api));
    }
    #[test]
    fn manager_join_and_route_tls_flags_parse() {
        let cli = Cli::try_parse_from([
            "minga",
            "manager",
            "--node-id",
            "4",
            "--runtime",
            "mock",
            "--bind",
            "127.0.0.1:7004",
            "--join",
            "--nats-cluster-route",
            "nats://manager-1:6222",
            "--nats-cluster-cert",
            "route.pem",
            "--nats-cluster-key",
            "route-key.pem",
            "--nats-cluster-ca",
            "ca.pem",
        ])
        .unwrap();
        let Command::Manager(args) = cli.command else {
            panic!("expected manager command");
        };
        assert!(args.manager.join);
        assert_eq!(args.manager.nats_cluster_routes, ["nats://manager-1:6222"]);
    }

    #[test]
    fn migration_command_defaults_to_dry_run_and_requires_manager_ids() {
        let cli = Cli::try_parse_from(["minga", "migrate-v1", "--manager-id", "1"]).unwrap();
        let Command::MigrateV1(args) = cli.command else {
            panic!("expected migration command");
        };
        assert!(!args.apply);
        assert_eq!(args.manager_ids, [1]);
        assert!(Cli::try_parse_from(["minga", "migrate-v1"]).is_err());
    }

    #[test]
    fn cas_overlap_detects_a_shared_certificate() {
        let ca_params = |name: &str| {
            let mut params = rcgen::CertificateParams::new(vec![name.to_string()]).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            params.distinguished_name = rcgen::DistinguishedName::new();
            params
                .distinguished_name
                .push(rcgen::DnType::CommonName, name);
            params
        };
        let root_key = rcgen::KeyPair::generate().unwrap();
        let root = ca_params("ca-one").self_signed(&root_key).unwrap();
        let ca1 = root.pem();
        let ca2 = ca_params("ca-two")
            .self_signed(&rcgen::KeyPair::generate().unwrap())
            .unwrap()
            .pem();
        let intermediate = ca_params("ca-one-intermediate")
            .signed_by(&rcgen::KeyPair::generate().unwrap(), &root, &root_key)
            .unwrap()
            .pem();
        let dir = tempdir().unwrap();
        let write = |file: &str, body: &str| {
            let path = dir.path().join(file);
            std::fs::write(&path, body).unwrap();
            path
        };
        let one = write("one.pem", &ca1);
        let two = write("two.pem", &ca2);
        let bundle = write("bundle.pem", &format!("{ca2}{ca1}"));
        assert!(cas_overlap(&one, &one).unwrap());
        assert!(
            cas_overlap(&one, &bundle).unwrap(),
            "a bundle containing the CA overlaps"
        );
        let child = write("intermediate.pem", &intermediate);
        assert!(
            cas_overlap(&one, &child).unwrap() && cas_overlap(&child, &one).unwrap(),
            "a root and an intermediate it issued overlap, in either order"
        );
        assert!(!cas_overlap(&one, &two).unwrap());
        assert!(!cas_overlap(&two, &child).unwrap());
        // Two `init-ca` roots share rcgen's default subject but not a key.
        let default_root = || {
            let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
            params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
            params
                .self_signed(&rcgen::KeyPair::generate().unwrap())
                .unwrap()
                .pem()
        };
        let route = write("route-root.pem", &default_root());
        let client = write("client-root.pem", &default_root());
        assert!(
            !cas_overlap(&route, &client).unwrap(),
            "independent roots with the same subject do not overlap"
        );
        assert!(!cas_overlap(&one, &dir.path().join("missing.pem")).unwrap());
    }

    #[test]
    fn loopback_binds_are_recognised() {
        for addr in [
            "127.0.0.1:7001",
            "127.0.0.2:7001",
            "[::1]:2375",
            "localhost:2375",
        ] {
            assert!(is_loopback_bind(addr), "{addr}");
        }
        for addr in ["0.0.0.0:7001", "10.0.0.1:7001", "[::]:2375", "node1:7001"] {
            assert!(!is_loopback_bind(addr), "{addr}");
        }
    }

    #[test]
    fn only_wildcard_binds_reach_task_bridge_gateways() {
        for addr in ["0.0.0.0:8080", "[::]:8080"] {
            assert!(is_wildcard_bind(addr), "{addr}");
        }
        for addr in [
            "127.0.0.1:8080",
            "[::1]:8080",
            "10.0.0.1:8080",
            "node1:8080",
        ] {
            assert!(!is_wildcard_bind(addr), "{addr}");
        }
    }

    #[test]
    fn port_of_reads_the_bind_port() {
        assert_eq!(port_of("0.0.0.0:7001"), Some(7001));
        assert_eq!(port_of("[::1]:9100"), Some(9100));
        assert_eq!(port_of("no-port"), None);
    }

    #[test]
    fn a_bare_compose_file_name_resolves_against_the_current_directory() {
        let cwd = std::env::current_dir().unwrap().canonicalize().unwrap();
        // `-c compose.yaml`, the default, used to leave relative sources unresolved.
        assert_eq!(project_dir("compose.yaml").as_deref(), Some(cwd.as_path()));
        assert_eq!(
            project_dir("./compose.yaml").as_deref(),
            Some(cwd.as_path())
        );

        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("compose.yaml");
        let want = dir.path().canonicalize().unwrap();
        assert_eq!(project_dir(file.to_str().unwrap()), Some(want));
        assert_eq!(project_dir("/nonexistent-minga-dir/compose.yaml"), None);
    }

    // ── migrate-v1 proxy-safety tests ─────────────────────────────────────────
    //
    // The two tests below prove both ACs from issue #139:
    //
    //   AC1: with HTTP_PROXY set, migrate-v1 sends no request to the proxy.
    //   AC2: migrate-v1 still works against a loopback API.
    //
    // We start a minimal axum "mock API" that speaks the two migrate-v1
    // endpoints (GET /minga/managers, POST /minga/managers/migrate-v1) and
    // separately a plain TCP socket acting as the "proxy".  The tests are
    // async (tokio) and do not manipulate global env state without cleanup.

    /// Spawn a single-use axum server on a random loopback port that answers
    /// the two migrate-v1 endpoints, then return its base URL and a shutdown
    /// handle.
    async fn start_mock_migrate_api(
        voters: Vec<u64>,
    ) -> (String, tokio::sync::oneshot::Sender<()>) {
        use axum::{
            extract::State,
            routing::{get, post},
            Json, Router,
        };
        use std::sync::Arc;

        #[derive(Clone)]
        struct S(Arc<Vec<u64>>);

        async fn list_voters(State(s): State<S>) -> Json<Vec<u64>> {
            Json((*s.0).clone())
        }
        async fn do_migrate() -> axum::http::StatusCode {
            axum::http::StatusCode::OK
        }

        let state = S(Arc::new(voters));
        let app = Router::new()
            .route("/minga/managers", get(list_voters))
            .route("/minga/managers/migrate-v1", post(do_migrate))
            .with_state(state);

        // Bind inside the async context so tokio owns the socket from the start.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let addr = listener.local_addr().unwrap();

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    rx.await.ok();
                })
                .await
                .ok();
        });
        (format!("http://{addr}"), tx)
    }

    /// Bind a TCP port that acts as the "proxy"; return the URL and the listener
    /// so the test can check whether anything connected to it.
    fn proxy_listener() -> (String, std::net::TcpListener) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind proxy listener");
        listener
            .set_nonblocking(true)
            .expect("set_nonblocking on proxy");
        let addr = listener.local_addr().unwrap();
        (format!("http://{addr}"), listener)
    }

    // AC1: with HTTP_PROXY set the migrate-v1 client must not contact the proxy.
    #[tokio::test]
    async fn migrate_v1_does_not_use_http_proxy() {
        let (api_url, _shutdown) = start_mock_migrate_api(vec![1, 2, 3]).await;
        let (proxy_url, proxy) = proxy_listener();

        // Point both common proxy variables at our sentinel listener.
        // We restore them after the test so we don't pollute parallel tests.
        let old_http = std::env::var("HTTP_PROXY").ok();
        let old_https = std::env::var("HTTPS_PROXY").ok();
        let old_all = std::env::var("ALL_PROXY").ok();
        std::env::set_var("HTTP_PROXY", &proxy_url);
        std::env::set_var("HTTPS_PROXY", &proxy_url);
        std::env::set_var("ALL_PROXY", &proxy_url);

        let result = run_migrate_v1(MigrateV1Args {
            api_url,
            api_token: Some("s3cr3t".into()),
            manager_ids: vec![1, 2, 3],
            apply: false,
        })
        .await;

        // Restore the env before any assert so a failure doesn't leave them set.
        match old_http {
            Some(v) => std::env::set_var("HTTP_PROXY", v),
            None => std::env::remove_var("HTTP_PROXY"),
        }
        match old_https {
            Some(v) => std::env::set_var("HTTPS_PROXY", v),
            None => std::env::remove_var("HTTPS_PROXY"),
        }
        match old_all {
            Some(v) => std::env::set_var("ALL_PROXY", v),
            None => std::env::remove_var("ALL_PROXY"),
        }

        // The command must succeed (dry run with all voters retained).
        assert_eq!(result, std::process::ExitCode::SUCCESS);

        // The proxy listener must have received zero connections: `.accept()`
        // on a non-blocking socket returns `WouldBlock` when nothing connected.
        let no_connection = match proxy.accept() {
            Err(e) => e.kind() == std::io::ErrorKind::WouldBlock,
            Ok(_) => false,
        };
        assert!(
            no_connection,
            "migrate-v1 sent a request to the HTTP proxy — admin token leaked"
        );
    }

    // AC2: migrate-v1 must complete successfully against a loopback API.
    #[tokio::test]
    async fn migrate_v1_works_against_loopback_api() {
        let (api_url, _shutdown) = start_mock_migrate_api(vec![1, 2, 3]).await;

        // Dry run: returns SUCCESS and prints the plan without applying.
        let result = run_migrate_v1(MigrateV1Args {
            api_url: api_url.clone(),
            api_token: Some("s3cr3t".into()),
            manager_ids: vec![1, 2, 3],
            apply: false,
        })
        .await;
        assert_eq!(result, std::process::ExitCode::SUCCESS);

        // Apply: returns SUCCESS when the POST endpoint confirms the migration.
        let result = run_migrate_v1(MigrateV1Args {
            api_url,
            api_token: Some("s3cr3t".into()),
            manager_ids: vec![1, 2, 3],
            apply: true,
        })
        .await;
        assert_eq!(result, std::process::ExitCode::SUCCESS);
    }
}

#[cfg(test)]
mod readiness_tests {
    use super::probe_readiness;
    use minga_state::StateStore;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::{Duration, Instant};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn readyz(addr: &str) -> u16 {
        let Ok(mut stream) = tokio::net::TcpStream::connect(addr).await else {
            return 0;
        };
        let request = format!("GET /readyz HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
        let mut response = String::new();
        if stream.write_all(request.as_bytes()).await.is_err()
            || stream.read_to_string(&mut response).await.is_err()
        {
            return 0;
        }
        response
            .split(' ')
            .nth(1)
            .and_then(|code| code.parse().ok())
            .unwrap_or(0)
    }

    /// Polls both `/readyz` endpoints until each answers `want`; returns how long it took.
    async fn both_answer(api: &str, metrics: &str, want: u16) -> Duration {
        let start = Instant::now();
        loop {
            let (a, m) = (readyz(api).await, readyz(metrics).await);
            if a == want && m == want {
                return start.elapsed();
            }
            assert!(
                start.elapsed() < Duration::from_secs(30),
                "api /readyz {a}, metrics /readyz {m}, want {want}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn both_readyz_endpoints_drop_a_cut_off_leader() {
        let listeners: Vec<_> = (0..3)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        let addrs: Vec<String> = listeners
            .iter()
            .map(|l| l.local_addr().unwrap().to_string())
            .collect();
        drop(listeners);
        let dirs: Vec<_> = (0..3).map(|_| tempfile::tempdir().unwrap()).collect();
        let peers = |me: usize| -> BTreeMap<u64, String> {
            (0..3)
                .filter(|i| *i != me)
                .map(|i| (i as u64 + 1, addrs[i].clone()))
                .collect()
        };
        let (s1, s2, s3) = tokio::try_join!(
            StateStore::open(1, &addrs[0], dirs[0].path(), peers(0)),
            StateStore::open(2, &addrs[1], dirs[1].path(), peers(1)),
            StateStore::open(3, &addrs[2], dirs[2].path(), peers(2)),
        )
        .unwrap();
        let mut stores = vec![s1, s2, s3];
        let leader_id = loop {
            let mut named = Vec::new();
            for store in &stores {
                named.push(store.current_leader().await);
            }
            if named[0].is_some() && named.iter().all(|n| *n == named[0]) {
                break named[0].unwrap();
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let leader = Arc::new(stores.remove((leader_id - 1) as usize));

        let api = minga_api::server::ApiServer::start(leader.clone(), "127.0.0.1:0")
            .await
            .unwrap();
        let ready = minga_telemetry::ReadyState::new();
        tokio::spawn(probe_readiness(
            Some(leader.clone()),
            minga_bus::MemoryBus::new(),
            ready.clone(),
            "default".into(),
            leader_id,
        ));
        let metrics = minga_telemetry::serve("127.0.0.1:0", ready)
            .await
            .unwrap()
            .to_string();

        both_answer(api.addr(), &metrics, 200).await;
        for follower in stores {
            follower.shutdown().await.unwrap();
        }
        let took = both_answer(api.addr(), &metrics, 503).await;
        // The quorum ack goes stale after 2 s (election_timeout_max); the probes poll each second.
        assert!(took < Duration::from_secs(5), "took {took:?}");
    }
}
