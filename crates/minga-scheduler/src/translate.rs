//! Translates a Compose [`Project`] into cluster state entities.
//!
//! This is the deploy path: `minga deploy` loads a Compose file, the
//! scheduler translates it into state [`Service`]s, [`Network`]s,
//! [`Volume`]s, [`Secret`]s and [`Config`]s, and those are proposed to
//! Raft. The reconcile loop (see [`crate::reconcile`]) then turns the
//! desired services into tasks.
//!
//! Naming convention: a Compose service `inference` in project `plant-7`
//! becomes state service `plant-7.inference`. Networks and volumes are
//! prefixed with the project name and underscore: `plant-7_default`.

use std::collections::HashMap;

use minga_compose::{
    AgentExtension, CapabilityGrant, DeployMode, DeviceCount, ListOrMap, Project, StringOrList,
    DEFAULT_NETWORK,
};
use minga_state::types::{
    AgentCapabilities, AgentDirGrant, AgentGrant, AgentSpec, Config as StateConfig, FailureAction,
    Hardening, Network, ResourceSpec, Secret, Service, ServiceMode, TmpfsMount, UpdateOrder,
    UpdatePolicy, Volume, DEFAULT_TENANT_ID, MAX_PIDS_LIMIT,
};
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TranslateError {
    #[error("service `{0}`: {1}")]
    Service(String, String),
    #[error("invalid memory value {0:?} in service `{1}`: {2}")]
    Memory(String, String, String),
    #[error("{0}")]
    Network(String),
}

/// The full set of state entities translated from a Compose project.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TranslatedStack {
    pub services: Vec<Service>,
    pub networks: Vec<Network>,
    pub volumes: Vec<Volume>,
    pub secrets: Vec<Secret>,
    pub configs: Vec<StateConfig>,
}

/// Translates a loaded Compose project into state entities for a stack.
///
/// `stack` is the deploy name (e.g. `plant-7`). It prefixes every entity
/// ID so multiple stacks can coexist in the same cluster.
/// `project_dir` is the directory of the Compose file; relative bind mount
/// sources are resolved against it. Pass `None` only in tests.
pub fn translate_project(
    project: &Project,
    stack: &str,
    project_dir: Option<&std::path::Path>,
) -> Result<TranslatedStack, TranslateError> {
    let mut out = TranslatedStack::default();

    for (name, svc) in &project.services {
        out.services
            .push(translate_service(name, svc, stack, project, project_dir)?);
    }

    out.networks = translate_networks(project, stack)?;
    out.volumes = translate_volumes(project, stack);
    out.secrets = translate_secrets(project, stack);
    out.configs = translate_configs(project, stack);

    Ok(out)
}

fn translate_service(
    name: &str,
    svc: &minga_compose::Service,
    stack: &str,
    project: &Project,
    project_dir: Option<&std::path::Path>,
) -> Result<Service, TranslateError> {
    // Check for x-minga-agent extension — agent services don't need an image.
    let agent_ext = svc
        .agent_extension()
        .map_err(|e| TranslateError::Service(name.to_string(), e))?;
    let egress_ext = svc
        .egress_extension()
        .map_err(|e| TranslateError::Service(name.to_string(), e))?;
    if agent_ext.is_some() && egress_ext.is_some() {
        return Err(TranslateError::Service(
            name.to_string(),
            minga_state::types::AGENT_EGRESS_UNSUPPORTED.into(),
        ));
    }

    let image = match &agent_ext {
        Some(_) => String::new(), // agent services have no container image
        None => svc.image.clone().filter(|i| !i.is_empty()).ok_or_else(|| {
            TranslateError::Service(name.to_string(), "`image` is required".into())
        })?,
    };

    let deploy = svc.deploy.clone().unwrap_or_default();
    if !deploy.labels.0.is_empty() {
        return Err(TranslateError::Service(
            name.to_owned(),
            "`deploy.labels` is not supported yet; deployment stopped before any API writes".into(),
        ));
    }

    let (replicas, mode) = match deploy.mode {
        DeployMode::Replicated => (deploy.replicas.unwrap_or(1), ServiceMode::Replicated),
        DeployMode::Global => (0, ServiceMode::Global),
        DeployMode::ReplicatedJob | DeployMode::GlobalJob => {
            return Err(TranslateError::Service(
                name.to_string(),
                "job modes are not supported yet".into(),
            ));
        }
    };

    let constraints = deploy
        .placement
        .as_ref()
        .map(|p| p.constraints.clone())
        .unwrap_or_default();

    // Environment: ListOrMap → HashMap. Keys with no value (pass-through
    // from the deploy environment) are resolved here from the process env.
    let mut env: HashMap<String, String> = svc
        .environment
        .0
        .iter()
        .map(|(k, v)| {
            let val = match v {
                Some(val) => val.clone(),
                None => std::env::var(k).unwrap_or_default(),
            };
            (k.clone(), val)
        })
        .collect();
    // Stack marker: the API path derives the same env from the Docker
    // stack-namespace label. Every consumer (DNS names, outbound labels,
    // filter pseudo-labels) reads it from here.
    env.entry("MINGA_STACK".to_string())
        .or_insert_with(|| stack.to_string());

    // A range such as `80-81:8080-8081` becomes one mapping per port; the
    // loader has checked both ranges are the same size. A single target with
    // a published range takes any port from it, as Docker does: the first.
    let mut ports = Vec::new();
    for (index, p) in svc.ports.iter().enumerate() {
        // The loader checks this too; a project built by hand must not widen
        // a port to every address because its `host_ip` does not parse.
        let host_ip = p
            .host_ip
            .as_deref()
            .map(|ip| {
                ip.parse::<std::net::IpAddr>().map_err(|_| {
                    TranslateError::Service(
                        name.to_string(),
                        format!("ports[{index}]: host_ip {ip:?} is not an IP address"),
                    )
                })
            })
            .transpose()?;
        ports.extend((p.target.start..=p.target.end).map(|target| {
            minga_state::types::PortMapping {
                host_ip,
                target,
                published: p.published.map(|published| {
                    if p.target.count() > 1 {
                        published.start + (target - p.target.start)
                    } else {
                        published.start
                    }
                }),
                protocol: p.protocol.clone(),
                // The loader accepts only `ingress` and `host`.
                mode: match p.mode.as_deref() {
                    Some("host") => minga_state::types::PortMode::Host,
                    _ => minga_state::types::PortMode::Ingress,
                },
            }
        }));
    }

    // Networks: service networks or the default network.
    let networks: Vec<String> = if svc.networks.is_empty() {
        vec![network_id(stack, DEFAULT_NETWORK)]
    } else {
        svc.networks.keys().map(|n| network_id(stack, n)).collect()
    };

    let resources = translate_resources(name, &deploy)?;

    // Secret references. A top-level `file:` source is refused outright:
    // the submitter's local path is not a path on the node that will run
    // the container.
    if let Some((secret, source)) = crate::secrets::unsupported_source_secret(project) {
        return Err(TranslateError::Service(
            name.to_string(),
            format!(
                "secret `{secret}` uses a `{source}` source, which is not supported. \
                 Provision the value on every eligible node and use `external: true`"
            ),
        ));
    }

    let declared: std::collections::HashSet<String> = project.secrets.keys().cloned().collect();
    let secrets = crate::secrets::translate_secret_refs(name, &svc.secrets, &declared, stack)
        .map_err(|e| TranslateError::Service(name.to_string(), e.to_string()))?;

    // Validate that referenced networks exist in the project.
    for net_name in svc.networks.keys() {
        if net_name != DEFAULT_NETWORK && !project.networks.contains_key(net_name) {
            return Err(TranslateError::Service(
                name.to_string(),
                format!("network `{net_name}` is not declared under top-level `networks`"),
            ));
        }
    }

    // Command/entrypoint override the image defaults at runtime. A string
    // is split into argv with shell quoting, as Compose does; it is not run
    // through a shell.
    let argv = |key: &str, value: &Option<StringOrList>| match value {
        None => Ok(Vec::new()),
        Some(StringOrList::List(args)) => Ok(args.clone()),
        Some(StringOrList::String(line)) => shlex::split(line).ok_or_else(|| {
            TranslateError::Service(
                name.to_string(),
                format!("`{key}` has an unterminated quote or trailing backslash: {line:?}"),
            )
        }),
    };
    let command = argv("command", &svc.command)?;
    let entrypoint = argv("entrypoint", &svc.entrypoint)?;

    // Labels: service labels plus the stack namespace label (Docker marks
    // stack resources the same way). A valueless label means empty string.
    let mut labels: HashMap<String, String> = svc
        .labels
        .0
        .iter()
        .map(|(k, v)| (k.clone(), v.clone().unwrap_or_default()))
        .collect();
    labels.insert("com.docker.stack.namespace".to_string(), stack.to_string());
    if egress_ext
        .as_ref()
        .is_some_and(|extension| extension.required)
    {
        labels.insert(
            minga_state::types::REQUIRED_EGRESS_LABEL.to_string(),
            "true".to_string(),
        );
    }

    // Healthcheck: durations are Go-style ("30s", "1m30s").
    let healthcheck = svc
        .healthcheck
        .as_ref()
        .map(|h| minga_state::types::Healthcheck {
            test: h.test.clone().map(|t| t.into_vec()).unwrap_or_default(),
            interval_secs: h.interval.as_deref().and_then(parse_duration_secs),
            timeout_secs: h.timeout.as_deref().and_then(parse_duration_secs),
            start_period_secs: h.start_period.as_deref().and_then(parse_duration_secs),
            retries: h.retries,
        });

    // Volumes: named volumes and binds are supported. Anonymous volumes
    // (no source) are materialized as node-local named volumes. tmpfs and
    // the other exotic kinds are refused loudly rather than dropped.
    let mut mounts = Vec::new();
    for vol in &svc.volumes {
        use minga_compose::VolumeKind;
        match vol.kind {
            VolumeKind::Volume => {
                let source = vol
                    .source
                    .clone()
                    .map(|s| volume_id(stack, &s))
                    .unwrap_or_else(|| volume_id(stack, &format!("anon-{name}-{}", mounts.len())));
                mounts.push(minga_state::types::ServiceMount {
                    kind: minga_state::types::MountKind::Volume,
                    source,
                    target: vol.target.clone(),
                    read_only: vol.read_only,
                });
            }
            VolumeKind::Bind => {
                let Some(raw_source) = vol.source.clone() else {
                    return Err(TranslateError::Service(
                        name.to_string(),
                        format!("bind mount `{}` has no source path", vol.target),
                    ));
                };
                // Resolve relative paths against the compose file's directory.
                let source = if std::path::Path::new(&raw_source).is_relative() {
                    if let Some(dir) = project_dir {
                        dir.join(&raw_source).display().to_string()
                    } else {
                        raw_source
                    }
                } else {
                    raw_source
                };
                mounts.push(minga_state::types::ServiceMount {
                    kind: minga_state::types::MountKind::Bind,
                    source,
                    target: vol.target.clone(),
                    read_only: vol.read_only,
                });
            }
            other => {
                return Err(TranslateError::Service(
                    name.to_string(),
                    format!("volume kind {other:?} is not supported (use named volumes or binds)"),
                ));
            }
        }
    }

    // Build the agent spec from the extension, if present.
    let agent = agent_ext.map(agent_extension_to_spec).map(Box::new);

    // Caught here: on the node it fails every start, and a stop-first
    // update would already have removed the old task.
    if let Some(user) = &svc.user {
        minga_state::types::validate_user(user).map_err(|e| {
            TranslateError::Service(name.to_string(), format!("invalid user {user:?}: {e}"))
        })?;
    }

    let update = match &deploy.update_config {
        None => UpdatePolicy::default(),
        Some(u) => compose_update_config_to_policy(u, name, "update_config")?,
    };

    // Translate restart policy from Compose deploy.restart_policy.
    let restart_policy = translate_restart_policy(&deploy.restart_policy, &svc.restart)
        .map_err(|e| TranslateError::Service(name.to_string(), e))?;

    // extra_hosts: `host-gateway` stays literal; the node turns it into the
    // host's address on the task's bridge when it writes /etc/hosts.
    let extra_hosts: Vec<(String, String)> = svc
        .extra_hosts
        .0
        .iter()
        .map(|(host, ip)| (host.clone(), ip.clone().unwrap_or_default()))
        .collect();

    // stop_grace_period is a Go-style duration; an unparseable value fails the
    // deploy loudly instead of being dropped.
    let stop_grace_period_secs = match &svc.stop_grace_period {
        None => None,
        Some(raw) => Some(parse_duration_secs(raw).ok_or_else(|| {
            TranslateError::Service(
                name.to_string(),
                format!("invalid stop_grace_period {raw:?}: expected e.g. \"60s\", \"1m30s\""),
            )
        })?),
    };
    // stop_signal must name a known signal; it is parsed again on the node.
    let stop_signal = match &svc.stop_signal {
        None => None,
        Some(raw) => {
            if minga_state::types::parse_signal(raw).is_none() {
                return Err(TranslateError::Service(
                    name.to_string(),
                    format!("invalid stop_signal {raw:?}: expected e.g. \"SIGINT\" or \"2\""),
                ));
            }
            Some(raw.clone())
        }
    };

    let service = Service {
        id: format!("{stack}.{name}"),
        tenant_id: DEFAULT_TENANT_ID.to_owned(),
        is_job: false,
        name: name.to_string(),
        image,
        replicas,
        mode,
        constraints,
        env,
        ports,
        networks,
        resources,
        agent,
        restart_policy,
        egress: egress_ext.map(egress_extension_to_policy),
        secrets,
        command,
        entrypoint,
        labels,
        healthcheck,
        mounts,
        user: svc.user.clone(),
        extra_hosts,
        update,
        rollback: match &deploy.rollback_config {
            None => None,
            Some(r) => Some(compose_update_config_to_policy(r, name, "rollback_config")?),
        },
        previous: None,
        stop_grace_period_secs,
        stop_signal,
        hardening: translate_hardening(name, svc, &deploy)?,
    };
    service
        .check_hardening()
        .map_err(|e| TranslateError::Service(name.to_string(), e))?;
    Ok(service)
}

/// `read_only`, `tmpfs`, `cap_drop`, `security_opt` and the process limit.
/// [`Service::check_hardening`] checks the values.
fn translate_hardening(
    name: &str,
    svc: &minga_compose::Service,
    deploy: &minga_compose::Deploy,
) -> Result<Hardening, TranslateError> {
    let err = |message: String| TranslateError::Service(name.to_string(), message);

    // Every container already runs with it, so there is nothing to store.
    if let Some(other) = svc
        .security_opt
        .iter()
        .find(|option| *option != "no-new-privileges:true")
    {
        return Err(err(format!(
            "security_opt {other:?} is not supported (only `no-new-privileges:true`)"
        )));
    }

    let deploy_pids = deploy
        .resources
        .as_ref()
        .and_then(|resources| resources.limits.as_ref()?.pids);
    let pids = match (svc.pids_limit, deploy_pids) {
        (Some(a), Some(b)) if a != b => {
            return Err(err(format!(
                "`pids_limit` is {a} but `deploy.resources.limits.pids` is {b}"
            )))
        }
        (a, b) => a.or(b),
    };
    let pids_limit = pids
        .map(|n| {
            u32::try_from(n).map_err(|_| {
                err(format!(
                    "process limit {n} is not between 1 and {MAX_PIDS_LIMIT}"
                ))
            })
        })
        .transpose()?;

    Ok(Hardening {
        read_only: svc.read_only.unwrap_or(false),
        tmpfs: svc
            .tmpfs
            .clone()
            .map(|entries| entries.into_vec())
            .unwrap_or_default()
            .iter()
            .map(|entry| parse_tmpfs(entry).map_err(|e| err(format!("tmpfs {entry:?}: {e}"))))
            .collect::<Result<_, _>>()?,
        cap_drop: svc
            .cap_drop
            .iter()
            .map(|cap| {
                minga_state::types::normalize_capability(cap)
                    .map_err(|e| err(format!("cap_drop: {e}")))
            })
            .collect::<Result<_, _>>()?,
        pids_limit,
    })
}

/// A Compose `tmpfs` entry: `path` or `path:option,...`.
fn parse_tmpfs(entry: &str) -> Result<TmpfsMount, String> {
    let (target, options) = entry.split_once(':').unwrap_or((entry, ""));
    let mut mount = TmpfsMount {
        target: target.to_string(),
        ..Default::default()
    };
    for option in options.split(',').filter(|option| !option.is_empty()) {
        match option.split_once('=') {
            Some(("size", size)) => mount.size_bytes = Some(parse_memory(size)?),
            Some(("mode", mode)) => {
                mount.mode = Some(
                    u32::from_str_radix(mode, 8).map_err(|_| format!("invalid mode {mode:?}"))?,
                );
            }
            // How every tmpfs is mounted.
            None if matches!(option, "rw" | "noexec" | "nosuid" | "nodev") => {}
            _ => {
                return Err(format!(
                    "option {option:?} is not supported (only `size` and `mode`)"
                ))
            }
        }
    }
    Ok(mount)
}

fn compose_update_config_to_policy(
    u: &minga_compose::UpdateConfig,
    service_name: &str,
    kind: &str,
) -> Result<UpdatePolicy, TranslateError> {
    Ok(UpdatePolicy {
        parallelism: u.parallelism.unwrap_or(1),
        order: match u.order.as_deref() {
            None | Some("stop-first") => UpdateOrder::StopFirst,
            Some("start-first") => UpdateOrder::StartFirst,
            Some(other) => {
                return Err(TranslateError::Service(
                    service_name.to_string(),
                    format!("unknown {kind}.order {other:?}"),
                ))
            }
        },
        delay_secs: u
            .delay
            .as_deref()
            .and_then(parse_duration_secs)
            .unwrap_or(0),
        monitor_secs: u
            .monitor
            .as_deref()
            .and_then(parse_duration_secs)
            .unwrap_or(UpdatePolicy::default().monitor_secs),
        failure_action: match u.failure_action.as_deref() {
            None | Some("pause") => FailureAction::Pause,
            Some("continue") => FailureAction::Continue,
            Some("rollback") => FailureAction::Rollback,
            Some(other) => {
                return Err(TranslateError::Service(
                    service_name.to_string(),
                    format!("unknown {kind}.failure_action {other:?}"),
                ))
            }
        },
    })
}

/// Translates Compose restart policy into Minga's `RestartPolicy`.
///
/// Compose `deploy.restart_policy` takes precedence over the legacy
/// `restart` string field. With neither, or without a `condition` (or an
/// empty one), the condition is `any`, as in Swarm and the Docker API path. An unknown
/// value is refused so the file never deploys with a different meaning,
/// and `restart` is checked even when `deploy.restart_policy` decides.
/// An attempt limit of 0 means unlimited, as in the Docker API.
fn translate_restart_policy(
    deploy_rp: &Option<minga_compose::RestartPolicy>,
    legacy_restart: &Option<String>,
) -> Result<minga_state::types::RestartPolicy, String> {
    use minga_state::types::{RestartCondition, RestartPolicy};

    let mut policy = RestartPolicy {
        condition: RestartCondition::Any,
        ..RestartPolicy::default()
    };

    // Legacy `restart:` field: "no", "always", "on-failure[:N]", "unless-stopped".
    // Empty (e.g. `${RESTART:-}`) counts as unset, as in Docker Compose.
    let legacy = match legacy_restart.as_deref() {
        None | Some("") => None,
        Some(restart) => Some(match restart.split_once(':') {
            None => match restart {
                "no" => (RestartCondition::None, None),
                "always" | "unless-stopped" => (RestartCondition::Any, None),
                "on-failure" => (RestartCondition::OnFailure, None),
                _ => return Err(unknown_restart(restart)),
            },
            Some(("on-failure", n)) => {
                let n: u32 = n.parse().map_err(|_| unknown_restart(restart))?;
                (RestartCondition::OnFailure, Some(n))
            }
            Some(_) => return Err(unknown_restart(restart)),
        }),
    };

    if let Some(rp) = deploy_rp {
        policy.condition = match rp.condition.as_deref() {
            // Empty (e.g. `${RESTART_CONDITION:-}`) counts as unset, as in Docker Compose.
            None | Some("") | Some("any") | Some("always") => RestartCondition::Any,
            Some("on-failure") => RestartCondition::OnFailure,
            Some("none") => RestartCondition::None,
            Some(other) => {
                return Err(format!(
                "unknown deploy.restart_policy.condition {other:?} (use none, on-failure or any)"
            ))
            }
        };
        if let Some(delay) = &rp.delay {
            policy.delay_secs = parse_duration_secs(delay).unwrap_or(1);
        }
        // A window of 0 means no window, as in the Docker API: the attempt
        // count then never resets.
        if let Some(window) = &rp.window {
            policy.window_secs = parse_duration_secs(window).filter(|&w| w > 0);
        }
        policy.max_attempts = rp.max_attempts;
    } else if let Some((condition, max_attempts)) = legacy {
        policy.condition = condition;
        policy.max_attempts = max_attempts;
    }
    policy.max_attempts = policy.max_attempts.filter(|&n| n > 0);

    Ok(policy)
}

fn unknown_restart(value: &str) -> String {
    format!("unknown restart {value:?} (use no, always, on-failure[:N] or unless-stopped)")
}

/// Parses a Go-style duration string (e.g. "5s", "1m30s") into seconds.
fn parse_duration_secs(s: &str) -> Option<u64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let mut total = 0u64;
    let mut num = String::new();
    for ch in s.chars() {
        if ch.is_ascii_digit() {
            num.push(ch);
        } else {
            let n: u64 = num.parse().ok()?;
            num.clear();
            total += match ch {
                's' => n,
                'm' => n * 60,
                'h' => n * 3600,
                _ => return None,
            };
        }
    }
    if !num.is_empty() {
        // Bare number — treat as seconds.
        let n: u64 = num.parse().ok()?;
        total += n;
    }
    Some(total)
}

/// Parses and validates an egress policy carried as JSON (the Docker API
/// label), applying the same rules as Compose `x-minga-egress`.
pub fn egress_policy_from_json(json: &str) -> Result<minga_state::types::EgressPolicy, String> {
    let extension: minga_compose::EgressExtension =
        serde_json::from_str(json).map_err(|error| error.to_string())?;
    extension.validate()?;
    Ok(egress_extension_to_policy(extension))
}

/// Converts a Compose `x-minga-egress` extension into a state policy.
fn egress_extension_to_policy(
    extension: minga_compose::EgressExtension,
) -> minga_state::types::EgressPolicy {
    use minga_state::types::{EgressAuth, EgressPolicy, EgressRoute};

    EgressPolicy {
        required: extension.required,
        routes: extension
            .routes
            .into_iter()
            .map(|route| EgressRoute {
                name: route.name,
                upstream_url: route.upstream_url,
                auth: route.auth.map(|auth| match auth {
                    minga_compose::EgressAuth::Bearer { secret } => EgressAuth::Bearer { secret },
                    minga_compose::EgressAuth::ApiKey { secret } => EgressAuth::ApiKey { secret },
                    minga_compose::EgressAuth::AwsSigv4 {
                        access_key_secret,
                        secret_key_secret,
                        session_token_secret,
                        region,
                        service,
                    } => EgressAuth::AwsSigv4 {
                        access_key_secret,
                        secret_key_secret,
                        session_token_secret,
                        region,
                        service,
                    },
                }),
                fallback: route.fallback,
                input_price_micros_per_million: route.input_price_micros_per_million,
                output_price_micros_per_million: route.output_price_micros_per_million,
            })
            .collect(),
        models: extension.models,
    }
}

fn agent_extension_to_spec(ext: AgentExtension) -> AgentSpec {
    let capabilities = AgentCapabilities {
        grants: ext
            .capabilities
            .grants
            .into_iter()
            .map(|grant| match grant {
                CapabilityGrant::Env => AgentGrant::Env,
                CapabilityGrant::Clock => AgentGrant::Clock,
                CapabilityGrant::Random => AgentGrant::Random,
                CapabilityGrant::Stdio => AgentGrant::Stdio,
                CapabilityGrant::Http => AgentGrant::Http,
            })
            .collect(),
        dirs: ext
            .capabilities
            .dirs
            .into_iter()
            .map(|dir| AgentDirGrant {
                host: dir.host,
                guest: dir.guest,
            })
            .collect(),
    };
    AgentSpec {
        module_ref: ext.module,
        fuel_limit: ext.fuel_limit,
        memory_limit: ext.memory_limit,
        timeout_secs: ext.timeout,
        token_budget: ext.token_budget,
        egress_url: ext.egress_url,
        prompt: ext.prompt,
        sandbox_env: ext.env,
        capabilities,
    }
}

fn translate_resources(
    name: &str,
    deploy: &minga_compose::Deploy,
) -> Result<ResourceSpec, TranslateError> {
    let Some(resources) = &deploy.resources else {
        return Ok(ResourceSpec::default());
    };

    let (cpus, memory_bytes) = match &resources.limits {
        Some(limits) => {
            let memory_bytes = match &limits.memory {
                Some(m) => parse_memory(m)
                    .map_err(|e| TranslateError::Memory(m.clone(), name.to_string(), e))?,
                None => 0,
            };
            (limits.cpus.unwrap_or(0.0), memory_bytes)
        }
        None => (0.0, 0),
    };

    // Compose puts device requests under `reservations`; `limits` is
    // accepted too. Both count.
    let gpus = [&resources.reservations, &resources.limits]
        .into_iter()
        .flatten()
        .flat_map(|r| &r.devices)
        .filter(|d| d.capabilities.iter().any(|c| c == "gpu"))
        .map(|d| match d.count {
            Some(DeviceCount::All) => u32::MAX,
            Some(DeviceCount::Count(n)) => n,
            None => 1,
        })
        .fold(0, u32::saturating_add);

    Ok(ResourceSpec {
        cpus,
        memory_bytes,
        gpus,
    })
}

/// Extract a subnet CIDR from a Compose IPAM config (raw YAML value).
/// Looks for `ipam.config[0].subnet`.
fn parse_ipam_subnet(ipam: &Option<serde_yaml::Value>) -> Option<String> {
    let ipam = ipam.as_ref()?;
    let config = ipam.get("config")?.as_sequence()?;
    let first = config.first()?;
    first.get("subnet")?.as_str().map(String::from)
}

fn translate_networks(project: &Project, stack: &str) -> Result<Vec<Network>, TranslateError> {
    for (name, net) in &project.networks {
        minga_net::overlay::check_driver_opts(name, net.driver_opts.keys().map(String::as_str))
            .map_err(TranslateError::Network)?;
    }
    let mut networks: Vec<Network> = project
        .networks
        .iter()
        .map(|(name, net)| Network {
            id: network_id(stack, name),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: net.name.clone().unwrap_or_else(|| network_id(stack, name)),
            driver: net.driver.clone().unwrap_or_else(|| "overlay".to_string()),
            attachable: net.attachable.unwrap_or(false),
            subnet: parse_ipam_subnet(&net.ipam),
            wg_port: None,
            labels: object_labels(&net.labels, net.external, stack),
        })
        .collect();

    // Ensure the default network exists if any service uses it implicitly.
    let uses_default = project.services.values().any(|svc| svc.networks.is_empty());
    let default_id = network_id(stack, DEFAULT_NETWORK);
    if uses_default && !networks.iter().any(|n| n.id == default_id) {
        networks.push(Network {
            id: default_id.clone(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: default_id,
            driver: "overlay".to_string(),
            attachable: false,
            subnet: None,
            wg_port: None,
            labels: object_labels(&ListOrMap::default(), None, stack),
        });
    }

    Ok(networks)
}

fn translate_volumes(project: &Project, stack: &str) -> Vec<Volume> {
    project
        .volumes
        .iter()
        .map(|(name, vol)| Volume {
            id: volume_id(stack, name),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: vol.name.clone().unwrap_or_else(|| volume_id(stack, name)),
            driver: vol.driver.clone().unwrap_or_else(|| "local".to_string()),
        })
        .collect()
}

fn translate_secrets(project: &Project, stack: &str) -> Vec<Secret> {
    project
        .secrets
        .iter()
        .map(|(name, secret)| Secret {
            id: secret_id(stack, name),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: name.clone(),
            labels: object_labels(&secret.labels, secret.external, stack),
        })
        .collect()
}

fn translate_configs(project: &Project, stack: &str) -> Vec<StateConfig> {
    project
        .configs
        .iter()
        .map(|(name, config)| StateConfig {
            id: config_id(stack, name),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: name.clone(),
            labels: object_labels(&config.labels, config.external, stack),
        })
        .collect()
}

/// The labels of a network, secret or config: its own and the stack namespace
/// label, by which `docker stack rm` finds what to remove. An `external` one
/// belongs to no stack and gets none.
fn object_labels(own: &ListOrMap, external: Option<bool>, stack: &str) -> HashMap<String, String> {
    if external == Some(true) {
        return HashMap::new();
    }
    let mut labels: HashMap<String, String> = own
        .0
        .iter()
        .map(|(k, v)| (k.clone(), v.clone().unwrap_or_default()))
        .collect();
    labels.insert("com.docker.stack.namespace".to_string(), stack.to_string());
    labels
}

// --- ID helpers ---------------------------------------------------------------

fn network_id(stack: &str, name: &str) -> String {
    format!("{stack}_{name}")
}

fn volume_id(stack: &str, name: &str) -> String {
    format!("{stack}_{name}")
}

fn secret_id(stack: &str, name: &str) -> String {
    format!("{stack}_{name}")
}

fn config_id(stack: &str, name: &str) -> String {
    format!("{stack}_{name}")
}

// --- memory parsing -----------------------------------------------------------

/// Parses a Compose memory string into bytes.
///
/// Accepts plain numbers (bytes) and suffixes `b`, `k`/`kb`/`kib`,
/// `m`/`mb`/`mib`, `g`/`gb`/`gib`, `t`/`tb`/`tib` (powers of 1024).
/// Decimals are allowed: `1.5G`.
pub fn parse_memory(s: &str) -> Result<u64, String> {
    let s = s.trim();
    if s.is_empty() {
        return Err("empty memory value".to_string());
    }

    let split = s.find(|c: char| c.is_ascii_alphabetic()).unwrap_or(s.len());
    let (num_str, suffix) = s.split_at(split);

    let value: f64 = num_str
        .trim()
        .parse()
        .map_err(|_| format!("invalid number {num_str:?}"))?;
    if value < 0.0 {
        return Err(format!("negative memory value {s:?}"));
    }

    let multiplier: f64 = match suffix.trim().to_lowercase().as_str() {
        "" | "b" => 1.0,
        "k" | "kb" | "kib" => 1024.0,
        "m" | "mb" | "mib" => 1024.0 * 1024.0,
        "g" | "gb" | "gib" => 1024.0 * 1024.0 * 1024.0,
        "t" | "tb" | "tib" => 1024.0 * 1024.0 * 1024.0 * 1024.0,
        other => return Err(format!("unknown memory suffix {other:?}")),
    };

    Ok((value * multiplier) as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hardened(keys: &str) -> Result<Hardening, String> {
        let yaml = format!("services:\n  web:\n    image: nginx\n{keys}");
        let options = minga_compose::LoadOptions::default();
        let loaded = minga_compose::load(&yaml, &options).map_err(|e| e.to_string())?;
        translate_project(&loaded.project, "shop", None)
            .map(|stack| stack.services[0].hardening.clone())
            .map_err(|e| e.to_string())
    }

    #[test]
    fn hardening_keys_are_carried() {
        let hardening = hardened(
            "    read_only: true\n    tmpfs: ['/tmp', '/run:size=64m,mode=755,noexec']\n    \
             cap_drop: [all, NET_RAW]\n    security_opt: ['no-new-privileges:true']\n    \
             pids_limit: 200\n",
        )
        .unwrap();
        assert!(hardening.read_only);
        assert_eq!(hardening.cap_drop, ["ALL", "CAP_NET_RAW"]);
        assert_eq!(hardening.pids_limit, Some(200));
        assert_eq!(hardening.tmpfs[0].target, "/tmp");
        assert_eq!(hardening.tmpfs[1].size_bytes, Some(64 << 20));
        assert_eq!(hardening.tmpfs[1].mode, Some(0o755));

        let limits = "    deploy: {resources: {limits: {pids: 100}}}\n";
        assert_eq!(hardened(limits).unwrap().pids_limit, Some(100));
        assert!(hardened("    read_only: false\n").unwrap().is_default());
    }

    #[test]
    fn hardening_that_cannot_be_applied_is_refused() {
        for (keys, named) in [
            (
                "    security_opt: ['seccomp:unconfined']\n",
                "seccomp:unconfined",
            ),
            (
                "    security_opt: ['no-new-privileges:false']\n",
                "no-new-privileges:false",
            ),
            ("    cap_drop: [NET_RAWW]\n", "NET_RAWW"),
            ("    tmpfs: '/tmp:exec'\n", "exec"),
            ("    tmpfs: '/tmp:uid=1000'\n", "uid=1000"),
            ("    tmpfs: '/proc'\n", "/proc"),
            ("    pids_limit: -1\n", "-1"),
            ("    pids_limit: 0\n", "0"),
            ("    pids_limit: 4097\n", "4097"),
            (
                "    pids_limit: 5\n    deploy: {resources: {limits: {pids: 6}}}\n",
                "pids_limit",
            ),
            (
                "    deploy: {resources: {reservations: {pids: 6}}}\n",
                "pids",
            ),
            ("    cap_add: [NET_ADMIN]\n", "cap_add"),
            ("    privileged: true\n", "privileged"),
        ] {
            let err = hardened(keys).unwrap_err();
            assert!(err.contains(named), "{keys}: {err}");
        }
    }

    #[test]
    fn memory_plain_bytes() {
        assert_eq!(parse_memory("512").unwrap(), 512);
        assert_eq!(parse_memory("0").unwrap(), 0);
    }

    #[test]
    fn memory_suffixes() {
        assert_eq!(parse_memory("1K").unwrap(), 1024);
        assert_eq!(parse_memory("512M").unwrap(), 512 * 1024 * 1024);
        assert_eq!(parse_memory("1G").unwrap(), 1024 * 1024 * 1024);
        assert_eq!(parse_memory("2T").unwrap(), 2 * 1024 * 1024 * 1024 * 1024);
    }

    #[test]
    fn memory_ib_suffixes() {
        assert_eq!(parse_memory("1KiB").unwrap(), 1024);
        assert_eq!(parse_memory("512MiB").unwrap(), 512 * 1024 * 1024);
        assert_eq!(parse_memory("1GiB").unwrap(), 1024 * 1024 * 1024);
    }

    #[test]
    fn memory_decimals() {
        assert_eq!(
            parse_memory("1.5G").unwrap(),
            (1.5 * 1024.0 * 1024.0 * 1024.0) as u64
        );
        assert_eq!(parse_memory("0.5K").unwrap(), 512);
    }

    #[test]
    fn memory_case_insensitive() {
        assert_eq!(parse_memory("512m").unwrap(), 512 * 1024 * 1024);
        assert_eq!(parse_memory("1g").unwrap(), 1024 * 1024 * 1024);
    }

    #[test]
    fn memory_errors() {
        assert!(parse_memory("").is_err());
        assert!(parse_memory("abc").is_err());
        assert!(parse_memory("1X").is_err());
        assert!(parse_memory("-1G").is_err());
    }

    // --- agent service translation tests ---------------------------------------

    fn make_compose_service(service_yaml: &str) -> minga_compose::Service {
        // Use the real loader to parse a single-service compose file.
        let yaml = format!("services:\n  test:\n{}", indent(service_yaml));
        let loaded = minga_compose::load(&yaml, &minga_compose::LoadOptions::default())
            .expect("compose should load");
        loaded.project.services.get("test").cloned().unwrap()
    }

    fn indent(s: &str) -> String {
        s.lines()
            .map(|line| format!("    {line}"))
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn empty_project() -> Project {
        minga_compose::load("services: {}", &minga_compose::LoadOptions::default())
            .expect("empty compose should load")
            .project
    }

    #[test]
    fn translate_agent_service() {
        let svc = make_compose_service(
            r#"
            x-minga-agent:
              module: ./agent.wasm
              fuel_limit: 1000000000
              memory_limit: 134217728
              timeout: 60
              token_budget: 100000
              egress_url: https://api.openai.com
              prompt: "You are helpful"
              capabilities:
                grants: [env, http]
                dirs:
                  - host: /srv/datasets
                    guest: /data
              env:
                MODEL: gpt-4o
            deploy:
              replicas: 2
            "#,
        );
        let result = translate_service("my-agent", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(result.id, "test.my-agent");
        assert!(
            result.image.is_empty(),
            "agent service should have no image"
        );
        assert_eq!(result.replicas, 2);
        let agent = result.agent.expect("should have agent spec");
        assert_eq!(agent.module_ref, "./agent.wasm");
        assert_eq!(agent.fuel_limit, Some(1_000_000_000));
        assert_eq!(agent.memory_limit, Some(134_217_728));
        assert_eq!(agent.timeout_secs, Some(60));
        assert_eq!(agent.token_budget, Some(100_000));
        assert_eq!(agent.egress_url.as_deref(), Some("https://api.openai.com"));
        assert_eq!(agent.prompt.as_deref(), Some("You are helpful"));
        assert!(agent.capabilities.grants.contains(&AgentGrant::Env));
        assert!(agent.capabilities.grants.contains(&AgentGrant::Http));
        assert_eq!(
            agent.capabilities.dirs,
            vec![AgentDirGrant {
                host: "/srv/datasets".to_string(),
                guest: "/data".to_string(),
            }]
        );
        assert_eq!(
            agent.sandbox_env.get("MODEL").map(String::as_str),
            Some("gpt-4o")
        );
    }

    #[test]
    fn translate_agent_service_minimal() {
        let svc = make_compose_service(
            r#"
            x-minga-agent:
              module: ./agent.wasm
            "#,
        );
        let result = translate_service("agent", &svc, "test", &empty_project(), None).unwrap();
        assert!(result.image.is_empty());
        let agent = result.agent.expect("should have agent spec");
        assert_eq!(agent.module_ref, "./agent.wasm");
        assert!(agent.fuel_limit.is_none());
        assert!(agent.token_budget.is_none());
    }

    #[test]
    fn translate_container_service_has_no_agent() {
        let svc = make_compose_service(
            r#"
            image: nginx:latest
            deploy:
              replicas: 1
            "#,
        );
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(result.image, "nginx:latest");
        assert!(
            result.agent.is_none(),
            "container service should have no agent spec"
        );
    }

    #[test]
    fn translate_container_service_requires_image() {
        // Bypass the loader (which validates image at project level) to test
        // translate_service's own validation.
        let svc = minga_compose::Service {
            image: None,
            ..Default::default()
        };
        let result = translate_service("web", &svc, "test", &empty_project(), None);
        assert!(result.is_err());
        let err = result.unwrap_err().to_string();
        assert!(err.contains("image"), "error should mention image: {err}");
    }

    #[test]
    fn translate_agent_service_no_image_needed() {
        // Agent service without image should NOT fail
        let svc = make_compose_service(
            r#"
            x-minga-agent:
              module: ./agent.wasm
            "#,
        );
        let result = translate_service("agent", &svc, "test", &empty_project(), None);
        assert!(result.is_ok(), "agent service without image should succeed");
    }

    #[test]
    fn translate_rejects_deploy_labels_before_api_writes() {
        let svc = make_compose_service(
            r#"
            image: nginx
            deploy:
              labels:
                - "traefik.enable=true"
            "#,
        );
        let error = translate_service("web", &svc, "test", &empty_project(), None)
            .unwrap_err()
            .to_string();
        assert_eq!(
            error,
            "service `web`: `deploy.labels` is not supported yet; deployment stopped before any API writes"
        );
    }

    #[test]
    fn translate_user_and_update_config() {
        let svc = make_compose_service(
            r#"
            image: nginx
            user: "0"
            deploy:
              update_config:
                parallelism: 2
                order: start-first
                delay: 10s
                monitor: 1m
                failure_action: rollback
            "#,
        );
        let service = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(service.user.as_deref(), Some("0"));
        assert_eq!(service.update.parallelism, 2);
        assert_eq!(service.update.order, UpdateOrder::StartFirst);
        assert_eq!(service.update.delay_secs, 10);
        assert_eq!(service.update.monitor_secs, 60);
        assert_eq!(service.update.failure_action, FailureAction::Rollback);
    }

    #[test]
    fn translate_accepts_named_users_and_rejects_malformed_ones() {
        for user in ["nginx", "app:staff", "1000:docker", "zitadel"] {
            let svc = make_compose_service(&format!("image: nginx\nuser: {user}\n"));
            let service = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
            assert_eq!(service.user.as_deref(), Some(user));
        }
        for user in ["\"app:\"", "\"a b\"", "\"-x\"", "\"a:b:c\""] {
            let svc = make_compose_service(&format!("image: nginx\nuser: {user}\n"));
            let err = translate_service("web", &svc, "test", &empty_project(), None).unwrap_err();
            assert!(err.to_string().contains("invalid user"), "{user}: {err}");
        }
    }

    #[test]
    fn translate_mixed_stack() {
        // A project with both container and agent services
        let container_svc = make_compose_service("image: nginx:latest\n");
        let agent_svc = make_compose_service(
            r#"
            x-minga-agent:
              module: ./agent.wasm
            "#,
        );
        let project = empty_project();

        let container = translate_service("web", &container_svc, "stack", &project, None).unwrap();
        let agent = translate_service("bot", &agent_svc, "stack", &project, None).unwrap();

        assert_eq!(container.image, "nginx:latest");
        assert!(container.agent.is_none());
        assert!(agent.image.is_empty());
        assert!(agent.agent.is_some());
    }

    #[test]
    fn gpu_reservation_counts_devices_under_reservations() {
        let gpus = |devices: &str| {
            let svc = make_compose_service(&format!(
                "image: i\ndeploy:\n  resources:\n    limits:\n      memory: 1G\n    reservations:\n      devices:\n{devices}"
            ));
            translate_service("web", &svc, "s", &empty_project(), None)
                .unwrap()
                .resources
                .gpus
        };
        let one = "        - driver: nvidia\n          count: 1\n          capabilities: [gpu]\n";
        let all = "        - capabilities: [gpu]\n          count: all\n";
        assert_eq!(gpus(one), 1);
        assert_eq!(gpus(&format!("{one}{one}")), 2);
        assert_eq!(gpus(all), u32::MAX);
        assert_eq!(gpus(&format!("{all}{all}")), u32::MAX, "saturates");
    }

    #[test]
    fn translate_agent_service_with_resources() {
        let svc = make_compose_service(
            r#"
            x-minga-agent:
              module: ./agent.wasm
            deploy:
              replicas: 1
              resources:
                limits:
                  cpus: "2.0"
                  memory: 512M
            "#,
        );
        let result = translate_service("agent", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(result.resources.cpus, 2.0);
        assert_eq!(result.resources.memory_bytes, 512 * 1024 * 1024);
        assert!(result.agent.is_some());
    }

    #[test]
    fn translate_agent_service_with_constraints() {
        let svc = make_compose_service(
            r#"
            x-minga-agent:
              module: ./agent.wasm
            deploy:
              placement:
                constraints:
                  - node.labels.gpu == true
            "#,
        );
        let result = translate_service("agent", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(
            result.constraints,
            vec!["node.labels.gpu == true".to_string()]
        );
    }

    #[test]
    fn translate_invalid_agent_extension_fails() {
        let svc = make_compose_service(
            r#"
            x-minga-agent:
              fuel_limit: "not-a-number"
            "#,
        );
        let result = translate_service("agent", &svc, "test", &empty_project(), None);
        assert!(result.is_err(), "invalid agent extension should fail");
    }
    #[test]
    fn agent_with_egress_policy_is_refused() {
        let svc = make_compose_service(
            r#"
            x-minga-agent:
              module: ./agent.wasm
              capabilities:
                grants: [http]
            x-minga-egress:
              required: true
              routes:
                - name: primary
                  upstream_url: https://api.openai.com
            "#,
        );
        let err = translate_service("bot", &svc, "test", &empty_project(), None).unwrap_err();
        assert!(
            err.to_string()
                .contains(minga_state::types::AGENT_EGRESS_UNSUPPORTED),
            "{err}"
        );
    }

    #[test]
    fn required_egress_policy_survives_compose_translation() {
        let required = make_compose_service(
            "image: alpine\nx-minga-egress:\n  required: true\n  routes:\n    - name: primary\n      upstream_url: https://api.openai.com\n",
        );
        let translated =
            translate_service("worker", &required, "test", &empty_project(), None).unwrap();
        assert_eq!(
            translated
                .labels
                .get(minga_state::types::REQUIRED_EGRESS_LABEL)
                .map(String::as_str),
            Some("true")
        );
        let policy = translated.egress.as_ref().unwrap();
        assert_eq!(policy.routes[0].name, "primary");
        let unrestricted = make_compose_service("image: alpine\n");
        let translated =
            translate_service("worker", &unrestricted, "test", &empty_project(), None).unwrap();
        assert!(!translated
            .labels
            .contains_key(minga_state::types::REQUIRED_EGRESS_LABEL));
    }

    // -- Restart policy tests --------------------------------------------------

    #[test]
    fn parse_duration_secs_simple() {
        assert_eq!(parse_duration_secs("5s"), Some(5));
        assert_eq!(parse_duration_secs("1m"), Some(60));
        assert_eq!(parse_duration_secs("1h"), Some(3600));
        assert_eq!(parse_duration_secs("90"), Some(90));
    }

    #[test]
    fn parse_duration_secs_compound() {
        assert_eq!(parse_duration_secs("1m30s"), Some(90));
        assert_eq!(parse_duration_secs("2h15m"), Some(8100));
    }

    #[test]
    fn parse_duration_secs_invalid() {
        assert_eq!(parse_duration_secs(""), None);
        assert_eq!(parse_duration_secs("abc"), None);
        assert_eq!(parse_duration_secs("5x"), None);
    }

    #[test]
    fn restart_policy_default_is_any() {
        // Swarm and the Docker API path restart a service that sets nothing.
        for yaml in [
            "image: nginx:latest",
            "image: nginx:latest\ndeploy:\n  restart_policy:\n    delay: 5s",
        ] {
            let svc = make_compose_service(yaml);
            let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
            assert_eq!(
                result.restart_policy.condition,
                minga_state::types::RestartCondition::Any,
                "{yaml}"
            );
        }
    }

    #[test]
    fn restart_policy_none_and_no_stay_none() {
        for yaml in [
            "image: nginx:latest\ndeploy:\n  restart_policy:\n    condition: none",
            "image: nginx:latest\nrestart: \"no\"",
        ] {
            let svc = make_compose_service(yaml);
            let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
            assert_eq!(
                result.restart_policy.condition,
                minga_state::types::RestartCondition::None,
                "{yaml}"
            );
        }
    }

    #[test]
    fn restart_on_failure_with_count() {
        let svc = make_compose_service("image: nginx:latest\nrestart: on-failure:3");
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(
            result.restart_policy.condition,
            minga_state::types::RestartCondition::OnFailure
        );
        assert_eq!(result.restart_policy.max_attempts, Some(3));
    }

    #[test]
    fn restart_policy_window_is_carried() {
        // #257: deploy.restart_policy.window was parsed and dropped.
        let svc = make_compose_service(
            "image: nginx:latest\ndeploy:\n  restart_policy:\n    condition: on-failure\n    max_attempts: 3\n    window: 60s",
        );
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(result.restart_policy.max_attempts, Some(3));
        assert_eq!(result.restart_policy.window_secs, Some(60));

        // Compound and hour-scale Go durations parse too.
        let svc = make_compose_service(
            "image: nginx:latest\ndeploy:\n  restart_policy:\n    window: 1m30s",
        );
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(result.restart_policy.window_secs, Some(90));

        // A zero or unparseable window means no window, as in the Docker API.
        for window in ["0s", "not-a-duration"] {
            let svc = make_compose_service(&format!(
                "image: nginx:latest\ndeploy:\n  restart_policy:\n    window: {window}"
            ));
            let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
            assert_eq!(
                result.restart_policy.window_secs, None,
                "window {window:?} must mean no window"
            );
        }

        // No window declared: the attempt count never resets.
        let svc = make_compose_service("image: nginx:latest\nrestart: on-failure:3");
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(result.restart_policy.window_secs, None);
    }

    #[test]
    fn restart_policy_unknown_value_is_refused() {
        for (yaml, value) in [
            (
                "image: nginx:latest\ndeploy:\n  restart_policy:\n    condition: sometimes",
                "\"sometimes\"",
            ),
            ("image: nginx:latest\nrestart: sometimes", "\"sometimes\""),
            (
                "image: nginx:latest\nrestart: sometimes\ndeploy:\n  restart_policy:\n    delay: 5s",
                "\"sometimes\"",
            ),
            (
                "image: nginx:latest\nrestart: on-failure:x",
                "\"on-failure:x\"",
            ),
        ] {
            let svc = make_compose_service(yaml);
            let err = translate_service("web", &svc, "test", &empty_project(), None)
                .unwrap_err()
                .to_string();
            assert!(
                err.contains("service `web`") && err.contains(value),
                "{err}"
            );
        }
    }

    #[test]
    fn restart_policy_from_deploy() {
        let svc = make_compose_service(
            r#"
            image: nginx:latest
            deploy:
              restart_policy:
                condition: on-failure
                delay: 5s
                max_attempts: 3
            "#,
        );
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(
            result.restart_policy.condition,
            minga_state::types::RestartCondition::OnFailure
        );
        assert_eq!(result.restart_policy.delay_secs, 5);
        assert_eq!(result.restart_policy.max_attempts, Some(3));
        assert_eq!(result.restart_policy.window_secs, None);
    }

    #[test]
    fn restart_policy_from_legacy_restart_field() {
        let svc = make_compose_service(
            r#"
            image: nginx:latest
            restart: always
            "#,
        );
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(
            result.restart_policy.condition,
            minga_state::types::RestartCondition::Any
        );
    }

    #[test]
    fn restart_policy_deploy_overrides_legacy() {
        let svc = make_compose_service(
            r#"
            image: nginx:latest
            restart: "no"
            deploy:
              restart_policy:
                condition: any
                delay: 10s
            "#,
        );
        let result = translate_service("web", &svc, "test", &empty_project(), None).unwrap();
        assert_eq!(
            result.restart_policy.condition,
            minga_state::types::RestartCondition::Any
        );
        assert_eq!(result.restart_policy.delay_secs, 10);
    }
}

#[cfg(test)]
mod fidelity_tests {
    use super::*;

    const FIDELITY: &str = r#"
services:
  worker:
    image: busybox:1
    command: ["sleep", "3600"]
    entrypoint: ["/bin/sh", "-c"]
    labels:
      traefik.enable: "true"
    healthcheck:
      test: ["CMD-SHELL", "wget -q localhost || exit 1"]
      interval: 10s
      timeout: 3s
      retries: 5
    volumes:
      - data:/data
      - /etc/minga:/config:ro
    deploy:
      placement:
        constraints:
          - node.labels.zone == edge
volumes:
  data:
"#;

    #[test]
    fn compose_fields_reach_state_service() {
        let project = minga_compose::load(FIDELITY, &minga_compose::LoadOptions::default())
            .expect("compose should load")
            .project;
        let stack = translate_project(&project, "shop", None).unwrap();
        let svc = &stack.services[0];

        assert_eq!(svc.command, vec!["sleep", "3600"]);
        assert_eq!(svc.entrypoint, vec!["/bin/sh", "-c"]);
        assert_eq!(svc.labels.get("traefik.enable").unwrap(), "true");
        assert_eq!(
            svc.labels.get("com.docker.stack.namespace").unwrap(),
            "shop"
        );

        let hc = svc.healthcheck.as_ref().expect("healthcheck carried");
        assert_eq!(hc.test[0], "CMD-SHELL");
        assert_eq!(hc.interval_secs, Some(10));
        assert_eq!(hc.timeout_secs, Some(3));
        assert_eq!(hc.retries, Some(5));

        assert_eq!(svc.constraints, vec!["node.labels.zone == edge"]);

        assert_eq!(svc.mounts.len(), 2);
        assert_eq!(svc.mounts[0].source, "shop_data");
        assert_eq!(svc.mounts[0].target, "/data");
        assert!(!svc.mounts[0].read_only);
        assert_eq!(svc.mounts[1].kind, minga_state::types::MountKind::Bind);
        assert_eq!(svc.mounts[1].source, "/etc/minga");
        assert_eq!(svc.mounts[1].target, "/config");
        assert!(svc.mounts[1].read_only);
    }

    fn translate_one(compose: &str) -> Result<Service, TranslateError> {
        let project = minga_compose::load(compose, &minga_compose::LoadOptions::default())
            .expect("compose should load")
            .project;
        translate_project(&project, "shop", None).map(|mut s| s.services.remove(0))
    }

    #[test]
    fn translate_carries_stop_grace_period_and_stop_signal() {
        let svc = translate_one(
            r#"
services:
  db:
    image: postgres:17
    stop_grace_period: 60s
    stop_signal: SIGINT
"#,
        )
        .unwrap();
        assert_eq!(svc.stop_grace_period_secs, Some(60));
        assert_eq!(svc.stop_signal.as_deref(), Some("SIGINT"));
    }

    #[test]
    fn translate_stop_keys_default_to_none() {
        let svc = translate_one(
            r#"
services:
  web:
    image: nginx
"#,
        )
        .unwrap();
        assert_eq!(svc.stop_grace_period_secs, None);
        assert_eq!(svc.stop_signal, None);
    }

    #[test]
    fn translate_rejects_invalid_stop_grace_period_and_signal() {
        let bad_grace = translate_one(
            r#"
services:
  db:
    image: postgres:17
    stop_grace_period: whenever
"#,
        );
        assert!(bad_grace.is_err());
        let bad_signal = translate_one(
            r#"
services:
  db:
    image: postgres:17
    stop_signal: SIGNOPE
"#,
        );
        assert!(bad_signal.is_err());
    }

    /// `docker stack rm` removes what carries the stack label (#289), so an
    /// `external` object must not get it.
    #[test]
    fn only_objects_the_stack_owns_carry_its_namespace_label() {
        let project = minga_compose::load(
            r#"
services:
  web:
    image: nginx
    networks: [own, theirs]
networks:
  own:
    labels:
      tier: front
      com.docker.stack.namespace: other
  theirs:
    external: true
secrets:
  key:
    external: true
configs:
  made:
    content: x
  provided:
    external: true
"#,
            &minga_compose::LoadOptions::default(),
        )
        .expect("compose should load")
        .project;
        let stack = translate_project(&project, "shop", None).unwrap();
        let labels = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let owned = labels(&[("com.docker.stack.namespace", "shop")]);
        let by_id: HashMap<&str, &HashMap<String, String>> = stack
            .networks
            .iter()
            .map(|n| (n.id.as_str(), &n.labels))
            .chain(stack.secrets.iter().map(|s| (s.id.as_str(), &s.labels)))
            .chain(stack.configs.iter().map(|c| (c.id.as_str(), &c.labels)))
            .collect();
        assert_eq!(
            by_id["shop_own"],
            &labels(&[("com.docker.stack.namespace", "shop"), ("tier", "front")])
        );
        assert_eq!(by_id["shop_made"], &owned);
        for external in ["shop_theirs", "shop_key", "shop_provided"] {
            assert!(by_id[external].is_empty(), "{external}");
        }
    }

    #[test]
    fn port_ranges_expand_to_one_mapping_per_port() {
        let svc = translate_one(
            "services:\n  web:\n    image: nginx\n    ports:\n      - \"80-81:8080-8081\"\n      \
             - target: 53\n        published: 5353\n        protocol: udp\n        mode: host\n",
        )
        .unwrap();
        let ports: Vec<_> = svc
            .ports
            .iter()
            .map(|p| (p.published, p.target, p.protocol.as_str(), p.mode))
            .collect();
        use minga_state::types::PortMode::{Host, Ingress};
        assert_eq!(
            ports,
            vec![
                (Some(80), 8080, "tcp", Ingress),
                (Some(81), 8081, "tcp", Ingress),
                (Some(5353), 53, "udp", Host),
            ]
        );
    }

    #[test]
    fn port_host_ip_reaches_every_mapping_and_no_host_ip_stays_none() {
        let svc = translate_one(
            "services:\n  web:\n    image: nginx\n    ports:\n      \
             - \"127.0.0.1:80-81:8080-8081\"\n      - \"[::1]:9000:9000\"\n      \
             - target: 7000\n        published: 7000\n        host_ip: 10.0.0.5\n      \
             - \"6000:6000\"\n",
        )
        .unwrap();
        let ports: Vec<_> = svc
            .ports
            .iter()
            .map(|p| (p.published, p.host_ip.map(|ip| ip.to_string())))
            .collect();
        assert_eq!(
            ports,
            vec![
                (Some(80), Some("127.0.0.1".to_string())),
                (Some(81), Some("127.0.0.1".to_string())),
                (Some(9000), Some("::1".to_string())),
                (Some(7000), Some("10.0.0.5".to_string())),
                // No host_ip: published on every node address, as before.
                (Some(6000), None),
            ]
        );
    }

    #[test]
    fn port_host_ip_that_does_not_parse_is_an_error_not_every_address() {
        let mut project = minga_compose::load(
            "services:\n  web:\n    image: nginx\n    ports: ['80:80']\n",
            &minga_compose::LoadOptions::default(),
        )
        .expect("compose should load")
        .project;
        project.services.get_mut("web").unwrap().ports[0].host_ip = Some("not-an-ip".into());
        let err = translate_project(&project, "shop", None).unwrap_err();
        assert!(err.to_string().contains("is not an IP address"), "{err}");
    }

    #[test]
    fn network_driver_opts_accept_only_encrypted() {
        let compose = |opt: &str| {
            format!(
                "services:\n  web:\n    image: nginx\n    networks: [front]\n\
                 networks:\n  front:\n    driver: overlay\n    driver_opts:\n      {opt}: \"1\"\n"
            )
        };
        translate_one(&compose("encrypted")).unwrap();
        let err = translate_one(&compose("com.docker.network.mtu")).unwrap_err();
        assert!(
            err.to_string().contains("`com.docker.network.mtu`"),
            "{err}"
        );
    }

    #[test]
    fn string_command_and_entrypoint_split_like_compose() {
        let svc = translate_one(
            r#"
services:
  api:
    image: python:3
    entrypoint: /docker-entrypoint.sh --verbose
    command: >
      gunicorn app:app
      --bind "0.0.0.0:8000"
      --log-level 'debug info'
"#,
        )
        .unwrap();
        assert_eq!(svc.entrypoint, vec!["/docker-entrypoint.sh", "--verbose"]);
        assert_eq!(
            svc.command,
            vec![
                "gunicorn",
                "app:app",
                "--bind",
                "0.0.0.0:8000",
                "--log-level",
                "debug info"
            ]
        );
    }

    #[test]
    fn string_command_with_unterminated_quote_fails_loudly() {
        let err = translate_one(
            r#"
services:
  api:
    image: busybox:1
    command: echo "oops
"#,
        )
        .unwrap_err();
        assert!(err.to_string().contains("unterminated quote"), "{err}");
    }
}
