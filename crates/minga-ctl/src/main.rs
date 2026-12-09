//! `minga-ctl` — companion CLI for Minga: contexts, stacks, services, health.

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use minga_ctl::api;
use minga_ctl::error::CtlError;
use minga_ctl::output::Format;
use minga_ctl::transport::{self, Connection};
use minga_ctl::{cmd, config, state};

/// Companion CLI for Minga: contexts, stack and service operations, health,
/// metrics and release management.
#[derive(Debug, Parser)]
#[command(name = "minga-ctl", version, about)]
struct Cli {
    /// Context to use for this command.
    #[arg(long, global = true)]
    context: Option<String>,
    /// Output format.
    #[arg(short = 'o', long, global = true, value_enum, default_value_t = Format::Table)]
    output: Format,
    /// Same as `--output json`.
    #[arg(long, global = true)]
    json: bool,
    /// Print IDs only; changes print nothing.
    #[arg(short, long, global = true)]
    quiet: bool,
    /// Print request and ssh traces on stderr, with credentials redacted.
    #[arg(long, global = true)]
    debug: bool,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Manage named contexts.
    #[command(subcommand)]
    Context(cmd::context::ContextCommand),
    /// Deploy, list, inspect and remove stacks.
    #[command(subcommand)]
    Stack(cmd::stack::StackCommand),
    /// List services, scale, update and roll them back.
    #[command(subcommand)]
    Service(cmd::service::ServiceCommand),
    /// Provision secrets on nodes and list secret metadata.
    #[command(subcommand)]
    Secret(cmd::secret::SecretCommand),
    /// Pull, list and remove images on nodes.
    #[command(subcommand)]
    Image(cmd::image::ImageCommand),
    /// Show the client build and the server's persisted Raft observations.
    Info,
    /// Inspect and decide tenant-scoped agent change requests.
    #[command(subcommand)]
    Change(cmd::change::ChangeCommand),
    /// Inspect API, Raft, bus, inventory and task health without changing cluster state.
    Doctor(cmd::doctor::DoctorArgs),
    /// Plan a release upgrade without changing cluster state.
    Upgrade(cmd::upgrade::UpgradeArgs),
    /// Check the API, and optionally a stack's services.
    Health(cmd::health::HealthArgs),
    /// Show the Prometheus metrics the cluster reports.
    Metrics,
    /// Log nodes in to private container registries.
    #[command(subcommand)]
    Registry(cmd::registry::RegistryCommand),
    /// Manage Raft managers.
    #[command(subcommand)]
    Manager(cmd::cluster::ManagerCommand),
    /// Inspect and update cluster nodes.
    #[command(subcommand)]
    Node(cmd::cluster::NodeCommand),
    /// Manage cluster networks.
    #[command(subcommand)]
    Network(cmd::cluster::NetworkCommand),
    /// Manage cluster configs.
    #[command(subcommand)]
    Config(cmd::cluster::ConfigCommand),
    /// Inspect cluster tasks.
    #[command(subcommand)]
    Task(cmd::cluster::TaskCommand),
    /// Show API version information.
    Version,
    /// Query agent request usage.
    #[command(subcommand)]
    Agent(AgentCommand),
}

#[derive(Debug, Subcommand)]
enum AgentCommand {
    /// Show retained per-request token and cost usage.
    Usage(cmd::usage::UsageArgs),
}

/// The output format after `--json` is folded in.
impl Cli {
    fn format(&self) -> Format {
        if self.json {
            Format::Json
        } else {
            self.output
        }
    }
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    match run(&cli) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err}");
            if let Some(hint) = err.hint() {
                eprintln!("hint: {hint}");
            }
            ExitCode::from(err.exit_code())
        }
    }
}

/// Runs the selected command.
fn run(cli: &Cli) -> Result<(), CtlError> {
    let (format, quiet) = (cli.format(), cli.quiet);
    match &cli.command {
        Command::Context(cmd) => cmd::context::run(cmd, format, quiet),
        Command::Stack(cmd) => api::block_on(async {
            let resolved = resolve(cli)?;
            let result = async {
                cmd.preflight(&resolved)?;
                let conn = transport::connect(&resolved, cli.debug).await?;
                cmd::stack::run(cmd, &conn, format, quiet).await
            }
            .await;
            audit(&resolved, cmd.audit(), &result);
            result
        }),
        Command::Service(cmd) => api::block_on(async {
            let resolved = resolve(cli)?;
            let result = async {
                let conn = transport::connect(&resolved, cli.debug).await?;
                cmd::service::run(cmd, &conn, &resolved, cli.debug, format, quiet).await
            }
            .await;
            audit(&resolved, cmd.audit(), &result);
            result
        }),
        Command::Secret(cmd) => api::block_on(async {
            let resolved = resolve(cli)?;
            let result = async {
                let conn = transport::connect(&resolved, cli.debug).await?;
                cmd::secret::run(cmd, &conn, &resolved, cli.debug, format, quiet).await
            }
            .await;
            audit(&resolved, cmd.audit(), &result);
            result
        }),
        Command::Image(cmd) => api::block_on(async {
            // `image prune` also needs the API, to learn the service and task
            // images that must survive; the other image commands are node-local.
            if matches!(cmd, cmd::image::ImageCommand::Prune { .. }) {
                let resolved = resolve(cli)?;
                let result = async {
                    let conn = transport::connect(&resolved, cli.debug).await?;
                    cmd::image::run_prune(cmd, &conn, &resolved, cli.debug, format, quiet).await
                }
                .await;
                audit(&resolved, cmd.audit(), &result);
                return result;
            }
            let resolved = resolve_target(cli)?;
            let result = cmd::image::run(cmd, &resolved, cli.debug, format, quiet).await;
            audit(&resolved, cmd.audit(), &result);
            result
        }),
        Command::Upgrade(args) => api::block_on(async {
            let resolved = resolve(cli)?;
            let result = async {
                let conn = transport::connect(&resolved, cli.debug).await?;
                cmd::upgrade::run(args, &conn, &resolved, format, quiet).await
            }
            .await;
            audit(&resolved, args.audit(), &result);
            result
        }),
        Command::Doctor(args) => api::block_on(async {
            let resolved = resolve(cli)?;
            let conn = transport::connect(&resolved, cli.debug).await?;
            cmd::doctor::run(args, &conn, &resolved, format, quiet).await
        }),
        Command::Info => api::block_on(async {
            let conn = connect(cli).await?;
            cmd::info::run(&conn.api, format, quiet).await
        }),
        Command::Health(args) => api::block_on(async {
            let conn = connect(cli).await?;
            cmd::health::run(args, &conn, format, quiet).await
        }),
        Command::Metrics => api::block_on(async {
            let conn = connect(cli).await?;
            cmd::metrics::run(&conn, format, quiet).await
        }),
        Command::Agent(AgentCommand::Usage(args)) => api::block_on(async {
            let conn = connect(cli).await?;
            cmd::usage::run(args, &conn, format, quiet).await
        }),
        Command::Change(command) => api::block_on(async {
            // Change requests authenticate with the context's client
            // certificate only, so a failing token supplier must not block them.
            let conn = transport::connect(&resolve_target(cli)?, cli.debug).await?;
            cmd::change::run(command, &conn.api, format, quiet).await
        }),
        Command::Manager(cmd) => {
            run_cluster(cli, cmd::cluster::ClusterCommand::Manager(cmd.clone()))
        }
        Command::Node(cmd) => run_cluster(cli, cmd::cluster::ClusterCommand::Node(cmd.clone())),
        Command::Network(cmd) => {
            run_cluster(cli, cmd::cluster::ClusterCommand::Network(cmd.clone()))
        }
        Command::Config(cmd) => run_cluster(cli, cmd::cluster::ClusterCommand::Config(cmd.clone())),
        Command::Task(cmd) => run_cluster(cli, cmd::cluster::ClusterCommand::Task(cmd.clone())),
        Command::Version => run_system_info(cli, true),
        Command::Registry(cmd) => api::block_on(cmd::registry::run(
            cmd,
            &resolve_target(cli)?,
            format,
            quiet,
            cli.debug,
        )),
    }
}

fn run_cluster(cli: &Cli, command: cmd::cluster::ClusterCommand) -> Result<(), CtlError> {
    api::block_on(async {
        let resolved = resolve(cli)?;
        let result = async {
            let conn = transport::connect(&resolved, cli.debug).await?;
            cmd::cluster::run(&command, &conn.api, cli.format(), cli.quiet).await
        }
        .await;
        audit(&resolved, command.audit(), &result);
        result
    })
}

fn run_system_info(cli: &Cli, version: bool) -> Result<(), CtlError> {
    api::block_on(async {
        let conn = connect(cli).await?;
        cmd::cluster::system_info(&conn.api, version, cli.format(), cli.quiet).await
    })
}

/// Connects to the selected context. The connection (and, once step 3 lands,
/// its SSH tunnel) lives until the command returns.
async fn connect(cli: &Cli) -> Result<Connection, CtlError> {
    transport::connect(&resolve(cli)?, cli.debug).await
}

/// Loads the config and resolves the selected context, with its API token.
fn resolve(cli: &Cli) -> Result<config::Resolved, CtlError> {
    let config = config::load()?;
    config::resolve(&config, cli.context.as_deref())
}

/// Like [`resolve`], without the API token, for node-local commands that
/// never call the API (`registry`, `image`).
fn resolve_target(cli: &Cli) -> Result<config::Resolved, CtlError> {
    let config = config::load()?;
    config::resolve_target(&config, cli.context.as_deref())
}

/// Appends the audit line for a command that changes state (`entry` is
/// `None` for reads). A failed append is a warning: by then the change has
/// already happened or failed.
fn audit(
    resolved: &config::Resolved,
    entry: Option<(&str, serde_json::Value)>,
    result: &Result<(), CtlError>,
) {
    let Some((command, args)) = entry else {
        return;
    };
    let target = resolved
        .context
        .ssh
        .as_deref()
        .unwrap_or(&resolved.endpoint);
    if let Err(err) = state::audit(&resolved.name, target, command, &args, result) {
        eprintln!("warning: could not write the audit log: {err}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn the_cli_definition_is_valid() {
        Cli::command().debug_assert();
    }

    #[test]
    fn json_overrides_the_output_format() {
        let cli = Cli::parse_from(["minga-ctl", "--json", "context", "list"]);
        assert_eq!(cli.format(), Format::Json);
    }

    #[test]
    fn the_output_format_defaults_to_table() {
        let cli = Cli::parse_from(["minga-ctl", "context", "list"]);
        assert_eq!(cli.format(), Format::Table);
    }

    #[test]
    fn agent_usage_accepts_customer_and_relative_since() {
        let cli = Cli::try_parse_from([
            "minga-ctl",
            "agent",
            "usage",
            "--customer",
            "acme",
            "--since",
            "30d",
        ])
        .unwrap();
        assert!(matches!(
            cli.command,
            Command::Agent(AgentCommand::Usage(_))
        ));
    }
}
