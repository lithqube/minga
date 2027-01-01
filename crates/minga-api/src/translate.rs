//! Translation between Docker Engine API types and Minga state types.
//!
//! Two directions:
//!
//! - **Inbound** ([`service_spec_to_state`]): Docker `ServiceSpec` (from
//!   `POST /services/create`) → Minga `Service`. Used when a Docker client
//!   creates a service.
//!
//! - **Outbound** ([`service_to_docker`], [`node_to_docker`],
//!   [`task_to_docker`], …): Minga state types → Docker API response
//!   types. Used when a Docker client lists or inspects resources.

use std::collections::HashMap;

use chrono::Utc;
use minga_bus::{TaskActualState, TaskStatusReport};
use minga_state::types::{
    AgentSpec, ClusterNode, Config as MingaConfig, FailureAction, Hardening, Network, NetworkId,
    NodeId, NodeStatus as MingaNodeStatus, PortMapping, ResourceSpec, RestartCondition,
    RestartPolicy, Secret as MingaSecret, SecretRef, Service, ServiceMode, Task, TaskState,
    TmpfsMount, UpdateOrder, UpdatePolicy, DEFAULT_TENANT_ID,
};

use crate::models;

/// Generic-resource kind that carries a service's GPU count.
const GPU_KIND: &str = "gpu";

/// `gpu` is ours; `NVIDIA-GPU` is what `docker service create
/// --generic-resource` users write.
fn is_gpu_kind(kind: &str) -> bool {
    kind.eq_ignore_ascii_case(GPU_KIND) || kind.eq_ignore_ascii_case("NVIDIA-GPU")
}

/// Fields `minga deploy` may change on the way through the Docker spec.
/// `name`: the spec has one `Name`, which becomes both id and name, so the
/// Compose service name (`web`) is stored as the id (`shop.web`). Anything
/// else the spec cannot carry must fail the deploy, not vanish.
pub const DOCKER_ROUND_TRIP_ALLOWED_DIFFERENCES: &[&str] = &["name"];

/// Checks that `svc` comes back unchanged from `service_to_docker` then
/// `service_spec_to_state`, the path `minga deploy` takes. `Err` names the
/// fields that did not survive.
pub fn docker_round_trip_check(svc: &Service) -> Result<(), String> {
    let back = service_spec_to_state(&service_to_docker(svc).Spec)?;
    let json = |s: &Service| serde_json::to_value(s).map_err(|e| e.to_string());
    let (before, after) = (json(svc)?, json(&back)?);
    let keys = |v: &serde_json::Value| -> Vec<String> {
        v.as_object()
            .into_iter()
            .flat_map(|o| o.keys().cloned())
            .collect()
    };
    let mut lost: Vec<String> = [keys(&before), keys(&after)]
        .concat()
        .into_iter()
        .filter(|key| {
            before.get(key) != after.get(key)
                && !DOCKER_ROUND_TRIP_ALLOWED_DIFFERENCES.contains(&key.as_str())
        })
        .collect();
    lost.sort();
    lost.dedup();
    if lost.is_empty() {
        Ok(())
    } else {
        Err(format!(
            "service '{}': the Docker service spec cannot carry {}",
            svc.id,
            lost.join(", ")
        ))
    }
}

/// Upper bound for direct service admission and change-request scaling.
pub(crate) const MAX_SERVICE_REPLICAS: u32 = 1000;

/// Service label that carries an agent workload's spec (JSON) through the
/// Docker API, which has no field for it. Stripped from state labels.
pub const AGENT_LABEL: &str = "minga.agent";
/// Service label that carries the service egress policy (JSON) through the
/// Docker API. Stripped from state labels.
pub const EGRESS_LABEL: &str = "minga.egress";
/// `GET /version` detail of an API that honours `PortConfig.HostIP`. An older
/// one ignores the field and would publish the port on every address.
pub const PORT_HOST_IP_FEATURE: &str = "PortHostIP";

/// Applies the Compose `x-minga-egress` rules to a policy that did not
/// come through Compose or the label (a state import). The stored form
/// round-trips through the label's JSON.
pub fn check_egress_policy(policy: &minga_state::types::EgressPolicy) -> Result<(), String> {
    let json = serde_json::to_string(policy).map_err(|e| e.to_string())?;
    minga_scheduler::egress_policy_from_json(&json).map(drop)
}

/// Keeps the reserved required-egress label in step with the policy.
pub fn sync_required_egress_label(svc: &mut Service) {
    let label = minga_state::types::REQUIRED_EGRESS_LABEL;
    match &svc.egress {
        Some(policy) if policy.required => {
            svc.labels.insert(label.to_owned(), "true".to_owned());
        }
        Some(_) => {
            svc.labels.remove(label);
        }
        None => {}
    }
}

// ---------------------------------------------------------------------------
// Inbound: Docker → Minga
// ---------------------------------------------------------------------------

/// Parses `PortConfig.HostIP`. An IPv6 address is refused: nodes publish
/// through IPv4 rules only, so the port would answer nowhere.
fn parse_host_ip(raw: Option<&str>) -> Result<Option<std::net::IpAddr>, String> {
    let Some(raw) = raw.filter(|raw| !raw.is_empty()) else {
        return Ok(None);
    };
    let ip: std::net::IpAddr = raw
        .parse()
        .map_err(|_| format!("port host address {raw:?} is not an IP address"))?;
    if ip.is_ipv6() && !ip.is_unspecified() {
        return Err(format!(
            "port host address {raw} is IPv6; nodes publish ports on IPv4 addresses only"
        ));
    }
    Ok(Some(ip))
}

/// Docker semantics: absent or zero Parallelism means all at once.
fn docker_update_config_to_policy(
    u: &models::UpdateConfig,
    service_name: &str,
    kind: &str,
) -> Result<UpdatePolicy, String> {
    Ok(UpdatePolicy {
        parallelism: u
            .Parallelism
            .map_or(0, |n| u32::try_from(n).unwrap_or(u32::MAX)),
        order: match u.Order.as_deref() {
            None | Some("stop-first") => UpdateOrder::StopFirst,
            Some("start-first") => UpdateOrder::StartFirst,
            Some(other) => {
                return Err(format!(
                    "service '{service_name}': unknown {kind} order {other:?}"
                ))
            }
        },
        delay_secs: u.Delay.map_or(0, |n| n.div_ceil(1_000_000_000)),
        monitor_secs: u.Monitor.map_or(UpdatePolicy::default().monitor_secs, |n| {
            n.div_ceil(1_000_000_000)
        }),
        failure_action: match u.FailureAction.as_deref() {
            None | Some("pause") => FailureAction::Pause,
            Some("continue") => FailureAction::Continue,
            Some("rollback") => FailureAction::Rollback,
            Some(other) => {
                return Err(format!(
                    "service '{service_name}': unknown {kind} failure action {other:?}"
                ))
            }
        },
    })
}

/// Makes a missing or null `capabilities` in agent JSON mean no grants. API
/// input is v9 or later; only pre-v9 stored records get the implicit `env`.
/// Serde would also decode a JSON array by position and skip this, so only
/// objects are accepted.
pub fn deny_omitted_capabilities(agent: &mut serde_json::Value) -> Result<(), String> {
    let agent = agent
        .as_object_mut()
        .ok_or_else(|| "agent spec must be a JSON object".to_owned())?;
    let capabilities = agent
        .entry("capabilities")
        .or_insert(serde_json::Value::Null);
    if capabilities.is_null() {
        *capabilities = serde_json::json!({});
    }
    Ok(())
}

/// Admission checks for an agent that need no node configuration. Caught here
/// like `user` below: the node refuses it on every start. `http` availability
/// and directory roots depend on node configuration, so only the node can
/// check them.
pub fn check_agent(agent: &AgentSpec) -> Result<(), String> {
    agent.capabilities.validate_dir_paths()?;
    if !agent.sandbox_env.is_empty()
        && !agent
            .capabilities
            .grants
            .contains(&minga_state::types::AgentGrant::Env)
    {
        return Err("agent sets sandbox_env without the env grant".to_owned());
    }
    Ok(())
}

/// Translates a Docker `ServiceSpec` into a Minga `Service`.
///
/// The Docker service `Name` (e.g. `mystack_web`) becomes the Minga
/// service ID. The stack namespace label (`com.docker.stack.namespace`)
/// is preserved in the service's env as `MINGA_STACK`.
pub fn service_spec_to_state(spec: &models::ServiceSpec) -> Result<Service, String> {
    let name = spec
        .Name
        .clone()
        .ok_or_else(|| "service spec missing Name".to_string())?;

    let container = spec
        .TaskTemplate
        .ContainerSpec
        .as_ref()
        .ok_or_else(|| format!("service '{name}': TaskTemplate.ContainerSpec is required"))?;

    let agent = spec
        .Labels
        .get(AGENT_LABEL)
        .map(|raw| {
            let invalid = |e: serde_json::Error| {
                format!("service '{name}': invalid {AGENT_LABEL} label: {e}")
            };
            let mut value: serde_json::Value = serde_json::from_str(raw).map_err(invalid)?;
            deny_omitted_capabilities(&mut value)
                .map_err(|e| format!("service '{name}': invalid {AGENT_LABEL} label: {e}"))?;
            serde_json::from_value::<AgentSpec>(value).map_err(invalid)
        })
        .transpose()?
        .map(Box::new);
    if let Some(agent) = &agent {
        check_agent(agent).map_err(|e| format!("service '{name}': {e}"))?;
    }

    let egress = spec
        .Labels
        .get(EGRESS_LABEL)
        .map(|raw| {
            minga_scheduler::egress_policy_from_json(raw)
                .map_err(|e| format!("service '{name}': invalid {EGRESS_LABEL} label: {e}"))
        })
        .transpose()?;
    if agent.is_some() && egress.is_some() {
        return Err(format!(
            "service '{name}': {}",
            minga_state::types::AGENT_EGRESS_UNSUPPORTED
        ));
    }

    if container.Image.is_empty() && agent.is_none() {
        return Err(format!("service '{name}': ContainerSpec.Image is required"));
    }

    // Refuse active hardening fields instead of silently dropping them: the
    // container would run with the defaults while the deployer believes
    // the requested isolation is in effect. Explicit no-ops (empty
    // lists/Privileges/nested strings, `SELinuxContext.Disable: false`,
    // `NoNewPrivileges: false`) ask for nothing and stay accepted. OCI also
    // always enables `NoNewPrivileges`, so a true value is already enforced by
    // the runtime.
    if container.Privileges.as_ref().is_some_and(|privileges| {
        privileges.CredentialSpec.as_ref().is_some_and(|spec| {
            spec.Config
                .as_deref()
                .is_some_and(|value| !value.is_empty())
                || spec.File.as_deref().is_some_and(|value| !value.is_empty())
                || spec
                    .Registry
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
        }) || privileges.SELinuxContext.as_ref().is_some_and(|context| {
            context.Disable == Some(true)
                || context
                    .User
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                || context
                    .Role
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                || context
                    .Type
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
                || context
                    .Level
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
        }) || privileges.Seccomp.as_ref().is_some_and(|options| {
            options
                .Mode
                .as_deref()
                .is_some_and(|value| !value.is_empty())
                || options
                    .Profile
                    .as_deref()
                    .is_some_and(|value| !value.is_empty())
        }) || privileges.AppArmor.as_ref().is_some_and(|options| {
            options
                .Mode
                .as_deref()
                .is_some_and(|value| !value.is_empty())
        })
    }) {
        return Err(format!(
            "service '{name}': ContainerSpec.Privileges is not supported"
        ));
    }
    if container.Ulimits.as_ref().is_some_and(|u| !u.is_empty()) {
        return Err(format!(
            "service '{name}': ContainerSpec.Ulimits is not supported"
        ));
    }
    // Same rule for the eight fields the model used to drop. No-ops: empty
    // map/list, `Init: false`, `Isolation: "default"`/empty, `OomScoreAdj: 0`.
    let non_empty = |list: &Option<Vec<String>>| list.as_ref().is_some_and(|l| !l.is_empty());
    let refused = [
        (
            "Sysctls",
            container.Sysctls.as_ref().is_some_and(|m| !m.is_empty()),
        ),
        ("CapabilityAdd", non_empty(&container.CapabilityAdd)),
        ("Init", container.Init == Some(true)),
        (
            "Isolation",
            container
                .Isolation
                .as_deref()
                .is_some_and(|v| !v.is_empty() && !v.eq_ignore_ascii_case("default")),
        ),
        ("Groups", non_empty(&container.Groups)),
        (
            "DNSConfig",
            container.DNSConfig.as_ref().is_some_and(|dns| {
                non_empty(&dns.Nameservers) || non_empty(&dns.Search) || non_empty(&dns.Options)
            }),
        ),
        (
            "Dir",
            container.Dir.as_deref().is_some_and(|v| !v.is_empty()),
        ),
        ("OomScoreAdj", container.OomScoreAdj.is_some_and(|v| v != 0)),
    ];
    if let Some((field, _)) = refused.iter().find(|(_, active)| *active) {
        return Err(format!(
            "service '{name}': ContainerSpec.{field} is not supported"
        ));
    }

    // Docker's defaults when a field is absent: condition `any`, and
    // MaxAttempts 0 means unlimited. Durations are nanoseconds; state
    // keeps whole seconds, rounded up so a positive delay never becomes 0.
    let restart_policy = match &spec.TaskTemplate.RestartPolicy {
        None => RestartPolicy {
            condition: RestartCondition::Any,
            ..RestartPolicy::default()
        },
        Some(p) => RestartPolicy {
            condition: match p.Condition.as_deref() {
                None | Some("any") => RestartCondition::Any,
                Some("on-failure") => RestartCondition::OnFailure,
                Some("none") => RestartCondition::None,
                Some(other) => {
                    return Err(format!(
                        "service '{name}': unknown restart condition {other:?}"
                    ))
                }
            },
            delay_secs: p.Delay.map_or(RestartPolicy::default().delay_secs, |n| {
                n.div_ceil(1_000_000_000)
            }),
            max_attempts: p
                .MaxAttempts
                .filter(|&n| n > 0)
                .map(|n| u32::try_from(n).unwrap_or(u32::MAX)),
            window_secs: p
                .Window
                .filter(|&n| n > 0)
                .map(|n| n.div_ceil(1_000_000_000)),
        },
    };

    // Caught here: on the node it fails every start, and a stop-first
    // update would already have removed the old task.
    let user = container.User.clone().filter(|u| !u.is_empty());
    if let Some(user) = &user {
        minga_state::types::validate_user(user)
            .map_err(|e| format!("service '{name}': invalid user {user:?}: {e}"))?;
    }

    let update = match &spec.UpdateConfig {
        None => UpdatePolicy::default(),
        Some(u) => docker_update_config_to_policy(u, &name, "update")?,
    };

    let rollback = match &spec.RollbackConfig {
        None => None,
        Some(r) => Some(docker_update_config_to_policy(r, &name, "rollback")?),
    };

    // Parse env list ("KEY=VAL") into a map.
    let mut env: HashMap<String, String> = HashMap::new();
    for e in &container.Env {
        if let Some((k, v)) = e.split_once('=') {
            env.insert(k.to_string(), v.to_string());
        } else {
            env.insert(e.clone(), String::new());
        }
    }

    // Stack namespace label.
    if let Some(stack) = spec.Labels.get("com.docker.stack.namespace") {
        env.entry("MINGA_STACK".to_string())
            .or_insert_with(|| stack.clone());
    }

    let mut hardening = Hardening {
        read_only: container.ReadOnly == Some(true),
        cap_drop: container
            .CapabilityDrop
            .iter()
            .flatten()
            .map(|cap| minga_state::types::normalize_capability(cap))
            .collect::<Result<_, _>>()
            .map_err(|e| format!("service '{name}': CapabilityDrop: {e}"))?,
        ..Default::default()
    };

    // Resources.
    let mut resources = ResourceSpec::default();
    if let Some(res) = &spec.TaskTemplate.Resources {
        let pids = |spec: &Option<models::ResourceSpec>| {
            spec.as_ref().and_then(|r| r.Pids).filter(|&pids| pids != 0)
        };
        if pids(&res.Reservations).is_some() {
            return Err(format!(
                "service '{name}': Resources.Reservations.Pids is not supported; \
                 set Resources.Limits.Pids"
            ));
        }
        // Zero asks for no limit of the service's own: the node's applies.
        hardening.pids_limit = pids(&res.Limits)
            .map(|pids| {
                u32::try_from(pids)
                    .map_err(|_| format!("service '{name}': invalid Pids limit {pids}"))
            })
            .transpose()?;
        // Only whole-GPU counts fit `resources.gpus`; anything else would
        // run without the device, so it is refused.
        if res
            .Limits
            .as_ref()
            .is_some_and(|l| l.GenericResources.is_some())
        {
            return Err(format!(
                "service '{name}': Resources.Limits.GenericResources is not supported; \
                 reserve a GPU under Resources.Reservations"
            ));
        }
        for generic in res
            .Reservations
            .iter()
            .flat_map(|r| r.GenericResources.iter().flatten())
        {
            match &generic.DiscreteResourceSpec {
                Some(d) if is_gpu_kind(&d.Kind) && generic.NamedResourceSpec.is_none() => {
                    let count = u32::try_from(d.Value).map_err(|_| {
                        format!(
                            "service '{name}': GPU reservation {} is out of range",
                            d.Value
                        )
                    })?;
                    resources.gpus = resources.gpus.saturating_add(count);
                }
                _ => {
                    return Err(format!(
                        "service '{name}': generic resource {generic:?} is not supported \
                         (only discrete `gpu` reservations)"
                    ))
                }
            }
        }
        if let Some(limits) = &res.Limits {
            if let Some(nano_cpus) = limits.NanoCPUs {
                resources.cpus = nano_cpus as f64 / 1_000_000_000.0;
            }
            if let Some(mem) = limits.MemoryBytes {
                resources.memory_bytes = mem.max(0) as u64;
            }
        }
    }

    // Networks from TaskTemplate.
    let networks: Vec<NetworkId> = spec
        .TaskTemplate
        .Networks
        .iter()
        .filter_map(|n| n.Target.clone())
        .collect();

    let ports: Vec<PortMapping> = spec
        .EndpointSpec
        .as_ref()
        .map(|ep| {
            ep.Ports
                .iter()
                .map(|p| {
                    let mode = match p.PublishMode.as_deref().unwrap_or("ingress") {
                        "ingress" => minga_state::types::PortMode::Ingress,
                        "host" => minga_state::types::PortMode::Host,
                        other => return Err(format!("unsupported port publish mode {other:?}")),
                    };
                    // Nodes match protocols exactly, so store the lowercase
                    // form; Docker treats an empty protocol as tcp.
                    let protocol = match p.Protocol.to_ascii_lowercase().as_str() {
                        "" | "tcp" => "tcp",
                        "udp" => "udp",
                        "sctp" => "sctp",
                        _ => return Err(format!("unsupported port protocol {:?}", p.Protocol)),
                    };
                    let host_ip = parse_host_ip(p.HostIP.as_deref())
                        .map_err(|e| format!("service '{name}': {e}"))?;
                    Ok(p.TargetPort.map(|target| PortMapping {
                        host_ip,
                        target: target as u16,
                        published: p.PublishedPort.map(|pp| pp as u16),
                        protocol: protocol.to_string(),
                        mode,
                    }))
                })
                .collect::<Result<Vec<_>, String>>()
                .map(|ports| ports.into_iter().flatten().collect())
        })
        .transpose()?
        .unwrap_or_default();
    // Mode and replicas.
    let (replicas, mode, is_job) = match &spec.Mode {
        Some(
            models::ServiceMode::Replicated { Replicas }
            | models::ServiceMode::ReplicatedJob { Replicas },
        ) => {
            let replicas = match u32::try_from(*Replicas) {
                Ok(replicas) if replicas <= MAX_SERVICE_REPLICAS => replicas,
                _ => return Err(format!("replicas must not exceed {MAX_SERVICE_REPLICAS}")),
            };
            let is_job = matches!(&spec.Mode, Some(models::ServiceMode::ReplicatedJob { .. }));
            (replicas, ServiceMode::Replicated, is_job)
        }
        Some(models::ServiceMode::Global {}) => (0, ServiceMode::Global, false),
        Some(models::ServiceMode::GlobalJob { .. }) => (0, ServiceMode::Global, true),
        None => (1, ServiceMode::Replicated, false),
    };

    // Placement constraints from TaskTemplate.Placement.
    let constraints: Vec<String> = spec
        .TaskTemplate
        .Placement
        .as_ref()
        .map(|p| p.Constraints.clone())
        .unwrap_or_default();

    // Swarm runs `Command` as the container's Entrypoint and `Args` as its
    // Cmd (`docker service create --entrypoint X img a b` sends
    // Command=[X], Args=[a, b]).
    let entrypoint = container.Command.clone();
    let command = container.Args.clone();

    // Healthcheck. Docker API durations are nanoseconds; state is seconds.
    let nanos = |v: Option<u64>| v.map(|n| n / 1_000_000_000);
    let healthcheck = container
        .Healthcheck
        .as_ref()
        .map(|h| minga_state::types::Healthcheck {
            test: h.Test.clone(),
            interval_secs: nanos(h.Interval),
            timeout_secs: nanos(h.Timeout),
            start_period_secs: nanos(h.StartPeriod),
            retries: h.Retries.and_then(|r| u32::try_from(r).ok()),
        });

    // Stop behaviour: Docker API grace period is already seconds.
    let stop_signal = match &container.StopSignal {
        None => None,
        Some(raw) => {
            if minga_state::types::parse_signal(raw).is_none() {
                return Err(format!(
                    "invalid stop_signal {raw:?}: expected e.g. \"SIGINT\" or \"2\""
                ));
            }
            Some(raw.clone())
        }
    };
    let stop_grace_period_secs = container.StopGracePeriod;

    // Mounts: named volumes and binds are supported; anything else is
    // refused rather than dropped.
    let mut mounts = Vec::new();
    for m in &container.Mounts {
        if m.mount_type == "tmpfs" {
            if m.ReadOnly == Some(true) || m.Source.as_deref().is_some_and(|s| !s.is_empty()) {
                return Err(format!(
                    "tmpfs mount `{}` must be writable and have no source",
                    m.Target
                ));
            }
            let options = m.TmpfsOptions.as_ref();
            hardening.tmpfs.push(TmpfsMount {
                target: m.Target.clone(),
                size_bytes: options
                    .and_then(|o| o.SizeBytes)
                    .filter(|&size| size != 0)
                    .map(|size| {
                        u64::try_from(size)
                            .map_err(|_| format!("tmpfs mount `{}`: invalid size {size}", m.Target))
                    })
                    .transpose()?,
                mode: options.and_then(|o| o.Mode),
            });
            continue;
        }
        let kind = match m.mount_type.as_str() {
            "volume" => minga_state::types::MountKind::Volume,
            "bind" => minga_state::types::MountKind::Bind,
            other => {
                return Err(format!(
                    "mount type {other:?} is not supported (use volumes, binds or tmpfs)"
                ));
            }
        };
        let Some(source) = m.Source.clone() else {
            return Err(format!("mount for target `{}` has no source", m.Target));
        };
        // The node would resolve a relative path against its own working
        // directory, which is not where the compose file is.
        if kind == minga_state::types::MountKind::Bind
            && !std::path::Path::new(&source).is_absolute()
        {
            return Err(format!(
                "bind mount source `{source}` for `{}` is relative; use an absolute path on the node \
                 (minga deploy resolves relative sources against the compose file's directory)",
                m.Target
            ));
        }
        mounts.push(minga_state::types::ServiceMount {
            kind,
            source,
            target: m.Target.clone(),
            read_only: m.ReadOnly.unwrap_or(false),
        });
    }

    // Secret references from TaskTemplate.ContainerSpec.
    //
    // Only references are carried. A Docker `SecretReference` names a
    // secret and the file it should appear as inside the container.
    let mut secrets = Vec::new();
    let mut targets = std::collections::HashSet::new();
    for reference in container.Secrets.iter().flatten() {
        if reference.SecretID.is_empty() || reference.SecretName.is_empty() {
            return Err("secret reference requires SecretID and SecretName".into());
        }
        let file = reference.File.as_ref();
        let name = file.map_or(reference.SecretName.as_str(), |f| f.Name.as_str());
        if name.is_empty()
            || matches!(name, "." | "..")
            || name.starts_with('-')
            || name.chars().any(|c| c == '/' || c.is_control())
        {
            return Err(format!(
                "secret reference has an invalid file name `{name}`"
            ));
        }
        // The Docker CLI sends its default file options with every secret
        // reference: UID/GID "0" and mode 0444. Both are honoured — the node
        // mounts secret files 0444 owned by the task's user — so the default
        // reference is accepted. Anything else is refused rather than
        // silently mounted with different permissions than asked for.
        if let Some(f) = file {
            let unsupported = (!f.UID.is_empty() && f.UID != "0")
                || (!f.GID.is_empty() && f.GID != "0")
                || (f.Mode != 0 && f.Mode != 0o444);
            if unsupported {
                return Err(format!(
                    "secret `{}` has unsupported UID/GID/Mode options (uid={}, gid={}, mode={:#o}); only uid/gid 0 and mode 0 or 0444 are honoured",
                    reference.SecretName, f.UID, f.GID, f.Mode
                ));
            }
        }
        let target = format!("/run/secrets/{name}");
        if !targets.insert(target.clone()) {
            return Err(format!("duplicate secret mount destination `{target}`"));
        }
        secrets.push(SecretRef::new(reference.SecretID.clone(), target));
    }

    // Swarm `Hosts` entries are `IP hostname [alias...]` (hosts(5)).
    let mut extra_hosts = Vec::new();
    for entry in &container.Hosts {
        let mut fields = entry.split_whitespace();
        match (fields.next(), fields.next()) {
            (Some(ip), Some(host)) => {
                extra_hosts.push((host.to_string(), ip.to_string()));
                extra_hosts.extend(fields.map(|alias| (alias.to_string(), ip.to_string())));
            }
            _ => {
                return Err(format!(
                    "service '{name}': host entry {entry:?} is not `IP hostname`"
                ))
            }
        }
    }

    let mut service = Service {
        id: name.clone(),
        tenant_id: DEFAULT_TENANT_ID.to_owned(),
        name,
        image: container.Image.clone(),
        replicas,
        mode,
        is_job,
        constraints,
        env,
        ports,
        networks,
        resources,
        agent,
        egress,
        restart_policy,
        secrets,
        command,
        entrypoint,
        labels: spec
            .Labels
            .iter()
            .filter(|(k, _)| k.as_str() != AGENT_LABEL && k.as_str() != EGRESS_LABEL)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        healthcheck,
        mounts,
        user,
        extra_hosts,
        update,
        rollback,
        previous: None,
        stop_grace_period_secs,
        stop_signal,
        hardening,
    };
    service
        .check_hardening()
        .map_err(|e| format!("service '{}': {e}", service.name))?;
    sync_required_egress_label(&mut service);
    Ok(service)
}

/// Translates a Docker `NetworkCreateRequest` into a Minga `Network`.
pub fn network_create_to_state(req: &models::NetworkCreateRequest) -> Network {
    let subnet = req
        .IPAM
        .as_ref()
        .and_then(|ipam| ipam.Config.first())
        .and_then(|c| c.Subnet.clone());

    Network {
        id: req.Name.clone(),
        tenant_id: DEFAULT_TENANT_ID.to_owned(),
        name: req.Name.clone(),
        driver: req.Driver.clone().unwrap_or_else(|| "overlay".to_string()),
        attachable: req.Attachable.unwrap_or(true),
        subnet,
        wg_port: None,
        labels: req.Labels.clone(),
    }
}

/// Translates a Docker `SecretSpec` into a Minga `Secret`.
///
/// Only metadata is carried. The secret *value* never enters Raft.
pub fn secret_spec_to_state(spec: &models::SecretSpec) -> MingaSecret {
    MingaSecret {
        id: spec.Name.clone(),
        tenant_id: DEFAULT_TENANT_ID.to_owned(),
        name: spec.Name.clone(),
        labels: spec.Labels.clone(),
    }
}

/// Translates a Docker `ConfigSpec` into a Minga `Config`.
pub fn config_spec_to_state(spec: &models::ConfigSpec) -> MingaConfig {
    MingaConfig {
        id: spec.Name.clone(),
        tenant_id: DEFAULT_TENANT_ID.to_owned(),
        name: spec.Name.clone(),
        labels: spec.Labels.clone(),
    }
}

// ---------------------------------------------------------------------------
// Outbound: Minga → Docker
// ---------------------------------------------------------------------------

/// Translates a Minga `Service` into a Docker `Service` API response.
pub fn service_to_docker(svc: &Service) -> models::Service {
    // State labels are authoritative (they always carry the stack
    // namespace); fall back to the env marker for pre-Gate-4 records.
    let mut labels = svc.labels.clone();
    if labels.is_empty() {
        if let Some(stack) = svc.env.get("MINGA_STACK") {
            labels.insert("com.docker.stack.namespace".to_string(), stack.clone());
        }
    }
    if let Some(agent) = &svc.agent {
        labels.insert(
            AGENT_LABEL.to_string(),
            serde_json::to_string(agent).expect("AgentSpec has only JSON-safe fields"),
        );
    }
    if let Some(egress) = &svc.egress {
        labels.insert(
            EGRESS_LABEL.to_string(),
            serde_json::to_string(egress).expect("EgressPolicy has only JSON-safe fields"),
        );
    }

    // Secret references, outbound. Only identifiers and targets — never a
    // value. A Docker client inspecting a service sees which secrets it
    // uses, not what they contain.
    let secrets: Option<Vec<models::SecretReference>> = if svc.secrets.is_empty() {
        None
    } else {
        Some(
            svc.secrets
                .iter()
                .map(|s| models::SecretReference {
                    SecretID: s.secret_id.clone(),
                    SecretName: s.secret_id.clone(),
                    File: Some(models::FileReference {
                        Name: s
                            .target
                            .rsplit('/')
                            .next()
                            .unwrap_or(&s.secret_id)
                            .to_string(),
                        // Secrets mount 0444 owned by the task's user (Docker's
                        // default); uid/gid stay unset because only 0 is
                        // honoured.
                        UID: String::new(),
                        GID: String::new(),
                        Mode: 0o444,
                    }),
                })
                .collect(),
        )
    };

    let nanos = |v: Option<u64>| v.map(|s| s * 1_000_000_000);
    let healthcheck = svc.healthcheck.as_ref().map(|h| models::Healthcheck {
        Test: h.test.clone(),
        Interval: nanos(h.interval_secs),
        Timeout: nanos(h.timeout_secs),
        Retries: h.retries.map(i64::from),
        StartPeriod: nanos(h.start_period_secs),
        StartInterval: None,
    });

    let mounts: Vec<models::Mount> = svc
        .mounts
        .iter()
        .map(|m| models::Mount {
            mount_type: match m.kind {
                minga_state::types::MountKind::Volume => "volume".to_string(),
                minga_state::types::MountKind::Bind => "bind".to_string(),
            },
            Source: Some(m.source.clone()),
            Target: m.target.clone(),
            ReadOnly: Some(m.read_only),
            BindOptions: None,
            VolumeOptions: None,
            TmpfsOptions: None,
        })
        .chain(svc.hardening.tmpfs.iter().map(|m| models::Mount {
            mount_type: "tmpfs".to_string(),
            Source: None,
            Target: m.target.clone(),
            ReadOnly: None,
            BindOptions: None,
            VolumeOptions: None,
            TmpfsOptions: Some(models::TmpfsOptions {
                SizeBytes: m.size_bytes.and_then(|size| i64::try_from(size).ok()),
                Mode: m.mode,
            }),
        }))
        .collect();

    let container_spec = models::ContainerSpec {
        Image: svc.image.clone(),
        Env: svc
            .env
            .iter()
            .filter(|(k, _)| k.as_str() != "MINGA_STACK")
            .map(|(k, v)| {
                if v.is_empty() {
                    k.clone()
                } else {
                    format!("{k}={v}")
                }
            })
            .collect(),
        Command: svc.entrypoint.clone(),
        Args: svc.command.clone(),
        Mounts: mounts,
        User: svc.user.clone(),
        Hosts: svc
            .extra_hosts
            .iter()
            .map(|(host, ip)| format!("{ip} {host}"))
            .collect(),
        Healthcheck: healthcheck,
        Secrets: secrets,
        StopGracePeriod: svc.stop_grace_period_secs,
        StopSignal: svc.stop_signal.clone(),
        ReadOnly: svc.hardening.read_only.then_some(true),
        CapabilityDrop: (!svc.hardening.cap_drop.is_empty())
            .then(|| svc.hardening.cap_drop.clone()),
        ..Default::default()
    };

    let mut limits = models::ResourceSpec::default();
    if svc.resources.cpus > 0.0 {
        limits.NanoCPUs = Some((svc.resources.cpus * 1_000_000_000.0) as i64);
    }
    if svc.resources.memory_bytes > 0 {
        limits.MemoryBytes = Some(svc.resources.memory_bytes as i64);
    }
    limits.Pids = svc.hardening.pids_limit.map(i64::from);
    let reservations = (svc.resources.gpus > 0).then(|| models::ResourceSpec {
        GenericResources: Some(vec![models::GenericResource {
            NamedResourceSpec: None,
            DiscreteResourceSpec: Some(models::DiscreteGenericResource {
                Kind: GPU_KIND.to_string(),
                Value: i64::from(svc.resources.gpus),
            }),
        }]),
        ..Default::default()
    });
    let resources = models::Resources {
        Limits: Some(limits),
        Reservations: reservations,
    };

    let networks: Vec<models::ServiceNetwork> = svc
        .networks
        .iter()
        .map(|n| models::ServiceNetwork {
            Target: Some(n.clone()),
            Aliases: vec![svc.name.clone()],
            DriverOpts: HashMap::new(),
            IPv4Address: None,
            IPv6Address: None,
        })
        .collect();

    let mode = match (svc.is_job, svc.mode) {
        (false, ServiceMode::Replicated) => models::ServiceMode::Replicated {
            Replicas: svc.replicas as u64,
        },
        (false, ServiceMode::Global) => models::ServiceMode::Global {},
        (true, ServiceMode::Replicated) => models::ServiceMode::ReplicatedJob {
            Replicas: svc.replicas as u64,
        },
        (true, ServiceMode::Global) => models::ServiceMode::GlobalJob {
            Replicas: svc.replicas as u64,
        },
    };

    let ports: Vec<models::PortConfig> = svc
        .ports
        .iter()
        .map(|p| models::PortConfig {
            Name: None,
            Protocol: p.protocol.clone(),
            TargetPort: Some(p.target as u32),
            PublishedPort: p.published.map(|pp| pp as u32),
            PublishMode: Some(
                match p.mode {
                    minga_state::types::PortMode::Ingress => "ingress",
                    minga_state::types::PortMode::Host => "host",
                }
                .to_string(),
            ),
            HostIP: Some(p.host_ip.map_or_else(String::new, |ip| ip.to_string())),
        })
        .collect();

    let endpoint_spec = if ports.is_empty() {
        None
    } else {
        Some(models::EndpointSpec {
            Mode: Some("vip".to_string()),
            Ports: ports,
        })
    };

    // `<tenant>.` off a qualified ID. The `default` tenant's IDs are bare.
    let name = (svc.tenant_id != DEFAULT_TENANT_ID)
        .then(|| svc.id.strip_prefix(&svc.tenant_id)?.strip_prefix('.'))
        .flatten()
        .unwrap_or(&svc.id);

    models::Service {
        ID: svc.id.clone(),
        Version: models::Version { Index: Some(1) },
        CreatedAt: Some(Utc::now()),
        UpdatedAt: Some(Utc::now()),
        Spec: models::ServiceSpec {
            // Docker's `Name` is unique to the caller, and `docker stack
            // deploy` finds existing services by it. Minga's `svc.name` can
            // be the bare Compose name, which collides across stacks, so
            // report the ID as the tenant would post it: posting this spec
            // back re-derives the same service.
            Name: Some(name.to_owned()),
            Labels: labels,
            TaskTemplate: models::TaskTemplate {
                ContainerSpec: Some(container_spec),
                Resources: Some(resources),
                RestartPolicy: Some(models::RestartPolicy {
                    Condition: Some(
                        match svc.restart_policy.condition {
                            RestartCondition::None => "none",
                            RestartCondition::OnFailure => "on-failure",
                            RestartCondition::Any => "any",
                        }
                        .to_string(),
                    ),
                    Delay: Some(svc.restart_policy.delay_secs * 1_000_000_000),
                    MaxAttempts: svc.restart_policy.max_attempts.map(u64::from),
                    Window: svc.restart_policy.window_secs.map(|s| s * 1_000_000_000),
                }),
                Networks: networks.clone(),
                LogDriver: None,
                ForceUpdate: None,
                Runtime: None,
                Placement: if svc.constraints.is_empty() {
                    None
                } else {
                    Some(models::Placement {
                        Constraints: svc.constraints.clone(),
                        Preferences: vec![],
                        Platforms: None,
                        MaxReplicas: None,
                    })
                },
                Platforms: vec![],
            },
            Mode: Some(mode),
            UpdateConfig: Some(models::UpdateConfig {
                Parallelism: Some(u64::from(svc.update.parallelism)),
                Delay: Some(svc.update.delay_secs * 1_000_000_000),
                Monitor: Some(svc.update.monitor_secs * 1_000_000_000),
                FailureAction: Some(
                    match svc.update.failure_action {
                        FailureAction::Pause => "pause",
                        FailureAction::Continue => "continue",
                        FailureAction::Rollback => "rollback",
                    }
                    .to_string(),
                ),
                Order: Some(
                    match svc.update.order {
                        UpdateOrder::StopFirst => "stop-first",
                        UpdateOrder::StartFirst => "start-first",
                    }
                    .to_string(),
                ),
                ..Default::default()
            }),
            RollbackConfig: svc.rollback.map(|r| models::UpdateConfig {
                Parallelism: Some(r.parallelism as u64),
                Delay: Some(r.delay_secs * 1_000_000_000),
                Monitor: Some(r.monitor_secs * 1_000_000_000),
                FailureAction: Some(
                    match r.failure_action {
                        FailureAction::Pause => "pause",
                        FailureAction::Continue => "continue",
                        FailureAction::Rollback => "rollback",
                    }
                    .to_string(),
                ),
                Order: Some(
                    match r.order {
                        UpdateOrder::StopFirst => "stop-first",
                        UpdateOrder::StartFirst => "start-first",
                    }
                    .to_string(),
                ),
                ..Default::default()
            }),
            Networks: networks,
            EndpointSpec: endpoint_spec,
        },
        Endpoint: None,
        UpdateStatus: Some(models::UpdateStatus {
            State: "completed".to_string(),
            StartedAt: None,
            CompletedAt: Some(Utc::now()),
            Message: None,
        }),
        TaskList: vec![],
    }
}

/// Translates a Minga `ClusterNode` into a Docker `Node` API response.
pub fn node_to_docker(node: &ClusterNode, is_leader: bool) -> models::Node {
    let role = if is_leader { "manager" } else { "worker" };
    let state = match node.status {
        MingaNodeStatus::Joining => "down",
        MingaNodeStatus::Active => "ready",
        MingaNodeStatus::Draining => "down",
        MingaNodeStatus::Left => "down",
    };

    let mut labels = node.labels.clone();
    labels.insert("minga.node.id".to_string(), node.id.to_string());

    let manager_status = if is_leader {
        Some(models::ManagerStatus {
            Leader: Some(true),
            Reachability: Some("reachable".to_string()),
            Addr: Some(node.address.clone()),
        })
    } else {
        None
    };

    models::Node {
        ID: node.id.to_string(),
        Version: models::Version { Index: Some(1) },
        CreatedAt: Some(Utc::now()),
        UpdatedAt: Some(Utc::now()),
        Spec: models::NodeSpec {
            Name: Some(format!("node-{}", node.id)),
            Labels: labels,
            Role: role.to_string(),
            Availability: match node.status {
                MingaNodeStatus::Draining => "drain",
                _ => "active",
            }
            .to_string(),
        },
        Description: models::NodeDescription {
            Hostname: Some(format!("node-{}", node.id)),
            Platform: models::Platform {
                Architecture: std::env::consts::ARCH.to_string(),
                OS: std::env::consts::OS.to_string(),
            },
            Resources: models::NodeResources {
                NanoCPUs: Some((node.capacity.cpus * 1_000_000_000.0) as i64),
                MemoryBytes: Some(node.capacity.memory_bytes as i64),
                GenericResources: HashMap::new(),
            },
            Engine: models::EngineDescription {
                EngineVersion: format!("{}-minga", models::MINGA_VERSION),
                Plugins: vec![],
                Labels: HashMap::new(),
            },
            TLSInfo: None,
        },
        Status: models::NodeStatus {
            State: state.to_string(),
            Message: None,
            Addr: Some(node.address.clone()),
        },
        ManagerStatus: manager_status,
    }
}

/// The short `TaskStatus.Message`: what the task is doing, or how it ended.
fn task_message(state: TaskState, last_exit_code: Option<i32>) -> String {
    match (state, last_exit_code) {
        (TaskState::Stopped | TaskState::Failed, Some(code)) => format!("exited with code {code}"),
        (TaskState::Pending, _) => "pending".into(),
        (TaskState::Assigned, _) => "assigned".into(),
        (TaskState::Starting, _) => "starting".into(),
        (TaskState::Running, _) => "started".into(),
        (TaskState::Stopping, _) => "shutting down".into(),
        (TaskState::Stopped, None) => "stopped".into(),
        (TaskState::Failed, None) => "failed".into(),
    }
}

fn docker_task_state(state: TaskState) -> (&'static str, &'static str) {
    match state {
        TaskState::Pending => ("pending", "running"),
        TaskState::Assigned => ("assigned", "running"),
        TaskState::Starting => ("preparing", "running"),
        TaskState::Running => ("running", "running"),
        TaskState::Stopping => ("shutdown", "shutdown"),
        TaskState::Stopped => ("complete", "shutdown"),
        TaskState::Failed => ("failed", "shutdown"),
    }
}

/// Translates a Raft desired task and optional MINGA_STATUS actual state into
/// a Docker `Task` API response.
///
/// `networks` (the cluster network list) resolves attachment names and
/// subnet prefixes for `NetworksAttachments` — the field Traefik's swarm
/// provider reads to discover a task's IP.
pub fn task_to_docker(
    task: &Task,
    actual: Option<&TaskStatusReport>,
    networks: &[Network],
) -> models::Task {
    let actual =
        actual.filter(|report| report.task_id == task.id && report.node_id == task.node_id);
    let actual_state = actual.map_or(task.state, |report| match report.state {
        TaskActualState::Starting => TaskState::Starting,
        TaskActualState::Running => TaskState::Running,
        TaskActualState::Stopped => TaskState::Stopped,
        TaskActualState::Failed => TaskState::Failed,
    });
    let (state, _) = docker_task_state(actual_state);
    let (_, desired_state) = docker_task_state(task.state);
    let last_exit_code = actual.map_or(task.last_exit_code, |report| report.last_exit_code);
    let last_error = actual.map_or(task.last_error.as_ref(), |report| {
        report.last_error.as_ref()
    });
    let restarts = actual.map_or(task.restarts, |report| report.restarts);

    // Task IDs are `{service}.{slot}.{revision}`.
    let slot = task
        .id
        .rsplit('.')
        .nth(1)
        .and_then(|s| s.parse::<i32>().ok());

    let container_spec = models::ContainerSpec {
        Image: task.spec.image.clone(),
        Env: task
            .spec
            .env
            .iter()
            .map(|(k, v)| {
                if v.is_empty() {
                    k.clone()
                } else {
                    format!("{k}={v}")
                }
            })
            .collect(),
        ..Default::default()
    };

    // Real IP assignments, in the shape service-discovery consumers read.
    // Addresses must carry the subnet prefix — Traefik's swarm provider
    // fails to parse a bare IP and yields a nil server URL. Every network
    // with task IPs has a stored subnet (the leader stores it first).
    let attachments: Vec<models::NetworkAttachment> = task
        .spec
        .ips
        .iter()
        .map(|(net_id, ip)| {
            let net = networks.iter().find(|n| &n.id == net_id);
            let prefix: Option<u8> = net
                .and_then(|n| n.subnet.as_deref())
                .and_then(|s| s.rsplit('/').next()?.parse().ok());
            let address = match prefix {
                Some(p) => format!("{ip}/{p}"),
                None => ip.clone(),
            };
            models::NetworkAttachment {
                Network: models::NetworkAttachmentNetwork {
                    ID: net_id.clone(),
                    Name: net.map(|n| n.name.clone()),
                },
                Addresses: vec![address],
            }
        })
        .collect();

    models::Task {
        ID: task.id.clone(),
        Version: models::Version { Index: Some(1) },
        CreatedAt: Some(Utc::now()),
        UpdatedAt: Some(Utc::now()),
        Name: Some(format!("{}.{}", task.service_id, slot.unwrap_or(0))),
        Labels: task.spec.labels.clone(),
        Spec: models::TaskSpec {
            ContainerSpec: Some(container_spec),
            Resources: None,
            RestartPolicy: None,
            Networks: vec![],
            LogDriver: None,
            ForceUpdate: None,
            Runtime: None,
            Placement: None,
            Platforms: vec![],
        },
        ServiceID: task.service_id.clone(),
        Slot: slot,
        NodeID: task.node_id.to_string(),
        AssignedGenericResources: None,
        Status: models::TaskStatus {
            Timestamp: Some(Utc::now()),
            State: state.to_string(),
            Message: Some(task_message(actual_state, last_exit_code)),
            Err: last_error.cloned(),
            ContainerStatus: last_exit_code.map(|code| models::ContainerStatus {
                ContainerID: actual.and_then(|report| report.container_id.clone()),
                PID: None,
                ExitCode: Some(code),
            }),
        },
        DesiredState: desired_state.to_string(),
        NetworksAttachments: attachments,
        MingaRestarts: Some(restarts),
    }
}

/// Translates a Minga `Network` into a Docker `NetworkResource` API response.
pub fn network_to_docker(net: &Network) -> models::NetworkResource {
    let ipam_config = net.subnet.as_ref().map(|s| models::IPAMConfig {
        Subnet: Some(s.clone()),
        IPRange: None,
        Gateway: None,
        AuxiliaryAddresses: HashMap::new(),
    });

    models::NetworkResource {
        Name: net.name.clone(),
        ID: net.id.clone(),
        Created: Some(Utc::now()),
        Scope: "swarm".to_string(),
        Driver: net.driver.clone(),
        EnableIPv6: false,
        IPAM: models::IPAM {
            Driver: Some("default".to_string()),
            Config: ipam_config.into_iter().collect(),
            Options: HashMap::new(),
        },
        Internal: false,
        Attachable: net.attachable,
        Ingress: false,
        Labels: net.labels.clone(),
        Options: HashMap::new(),
        Containers: HashMap::new(),
    }
}

/// Translates a Minga `Secret` into a Docker `Secret` API response.
pub fn secret_to_docker(secret: &MingaSecret) -> models::Secret {
    models::Secret {
        ID: secret.id.clone(),
        Version: models::Version { Index: Some(1) },
        CreatedAt: Some(Utc::now()),
        UpdatedAt: Some(Utc::now()),
        Spec: models::SecretSpecResponse {
            Name: secret.name.clone(),
            Labels: secret.labels.clone(),
            Templating: None,
            Driver: None,
        },
    }
}

/// Translates a Minga `Config` into a Docker `Config` API response.
pub fn config_to_docker(config: &MingaConfig) -> models::Config {
    models::Config {
        ID: config.id.clone(),
        Version: models::Version { Index: Some(1) },
        CreatedAt: Some(Utc::now()),
        UpdatedAt: Some(Utc::now()),
        Spec: models::ConfigSpecResponse {
            Name: config.name.clone(),
            Labels: config.labels.clone(),
            Templating: None,
            Driver: None,
        },
    }
}

/// Cluster stats for building a `SystemInfo` response.
pub struct ClusterStats {
    pub node_id: NodeId,
    pub node_addr: String,
    pub is_leader: bool,
    pub total_nodes: usize,
    pub manager_count: usize,
    pub running_tasks: usize,
    pub total_tasks: usize,
    pub services_count: usize,
}

/// Builds a `SystemInfo` response from cluster state.
pub fn system_info(stats: &ClusterStats) -> models::SystemInfo {
    let node_id = stats.node_id;
    let node_addr = &stats.node_addr;
    let is_leader = stats.is_leader;
    let total_nodes = stats.total_nodes;
    let manager_count = stats.manager_count;
    let running_tasks = stats.running_tasks;
    let total_tasks = stats.total_tasks;
    let services_count = stats.services_count;
    let swarm = models::SwarmInfo {
        NodeID: node_id.to_string(),
        NodeAddr: Some(node_addr.to_string()),
        LocalNodeState: "active".to_string(),
        ControlAvailable: is_leader,
        Error: None,
        RemoteManagers: None,
        Cluster: Some(models::ClusterInfo {
            ID: "minga-cluster".to_string(),
            Version: models::Version { Index: Some(1) },
            CreatedAt: Some(Utc::now()),
            UpdatedAt: Some(Utc::now()),
            Spec: models::ClusterSpec {
                Name: "default".to_string(),
                Labels: HashMap::new(),
                Orchestration: models::OrchestrationSpec {
                    TaskHistoryRetentionLimit: Some(5),
                },
                Raft: models::RaftSpec {
                    SnapshotInterval: Some(10000),
                    KeepOldSnapshots: Some(0),
                    LogEntriesForSlowFollowers: Some(500),
                    ElectionTick: Some(3),
                    HeartbeatTick: Some(1),
                },
                Dispatcher: Some(models::DispatcherSpec {
                    HeartbeatPeriod: Some(5_000_000_000),
                }),
                CAConfig: None,
                TaskDefaults: None,
                EncryptionConfig: None,
            },
            RootRotationInProgress: Some(false),
            DataPathPort: Some(4789),
            DefaultAddrPool: Some(vec!["10.100.0.0/16".to_string()]),
            SubnetSize: Some(24),
        }),
        Managers: Some(manager_count as i32),
        Nodes: Some(total_nodes as i32),
    };

    models::SystemInfo {
        ID: format!("MING:{node_id:024X}"),
        Containers: Some(total_tasks as i32),
        ContainersRunning: Some(running_tasks as i32),
        ContainersPaused: Some(0),
        ContainersStopped: Some((total_tasks - running_tasks) as i32),
        Images: Some(services_count as i32),
        Driver: "overlay2".to_string(),
        LoggingDriver: Some("json-file".to_string()),
        CgroupDriver: Some("systemd".to_string()),
        CgroupVersion: Some("2".to_string()),
        Plugins: Some(models::PluginsInfo {
            Volume: vec!["local".to_string()],
            Network: vec!["overlay".to_string(), "bridge".to_string()],
            Authorization: vec![],
        }),
        MemoryLimit: Some(true),
        SwapLimit: Some(true),
        KernelMemoryTCP: Some(true),
        OomKillDisable: Some(false),
        Swarm: swarm,
        ServerVersion: format!("{}-minga", models::MINGA_VERSION),
        OperatingSystem: format!("Minga ({})", std::env::consts::OS),
        OSType: Some(std::env::consts::OS.to_string()),
        Architecture: std::env::consts::ARCH.to_string(),
        Name: Some(format!("minga-{node_id}")),
        DockerRootDir: Some("/var/lib/minga".to_string()),
        ExperimentalBuild: Some(false),
        LiveRestoreEnabled: Some(false),
    }
}

/// Builds a `VersionInfo` response.
pub fn version_info() -> models::VersionInfo {
    models::VersionInfo {
        Platform: models::PlatformInfo {
            Name: "Minga".to_string(),
        },
        Components: vec![models::ComponentVersion {
            Name: "Engine".to_string(),
            Version: models::MINGA_VERSION.to_string(),
            Details: Some(HashMap::from([(
                PORT_HOST_IP_FEATURE.to_string(),
                "true".to_string(),
            )])),
        }],
        Version: models::MINGA_VERSION.to_string(),
        ApiVersion: models::API_VERSION.to_string(),
        MinAPIVersion: models::MIN_API_VERSION.to_string(),
        GitCommit: models::MINGA_GIT_COMMIT.map(str::to_owned),
        GoVersion: None,
        Os: std::env::consts::OS.to_string(),
        Arch: std::env::consts::ARCH.to_string(),
        KernelVersion: None,
        BuildTime: None,
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use minga_state::types::{NodeStatus as MingaNodeStatus, TaskSpec};

    fn sample_docker_spec() -> models::ServiceSpec {
        let mut labels = HashMap::new();
        labels.insert(
            "com.docker.stack.namespace".to_string(),
            "mystack".to_string(),
        );

        models::ServiceSpec {
            Name: Some("mystack_web".to_string()),
            Labels: labels,
            TaskTemplate: models::TaskTemplate {
                ContainerSpec: Some(models::ContainerSpec {
                    Image: "nginx:1.25".to_string(),
                    Env: vec!["FOO=bar".to_string(), "EMPTY".to_string()],
                    ..Default::default()
                }),
                Resources: Some(models::Resources {
                    Limits: Some(models::ResourceSpec {
                        NanoCPUs: Some(500_000_000),
                        MemoryBytes: Some(536_870_912),
                        ..Default::default()
                    }),
                    Reservations: None,
                }),
                Networks: vec![models::ServiceNetwork {
                    Target: Some("mystack_default".to_string()),
                    ..Default::default()
                }],
                ..Default::default()
            },
            Mode: Some(models::ServiceMode::Replicated { Replicas: 3 }),
            EndpointSpec: Some(models::EndpointSpec {
                Mode: Some("vip".to_string()),
                Ports: vec![models::PortConfig {
                    HostIP: None,
                    Name: None,
                    Protocol: "tcp".to_string(),
                    TargetPort: Some(80),
                    PublishedPort: Some(8080),
                    PublishMode: Some("ingress".to_string()),
                }],
            }),
            ..Default::default()
        }
    }

    #[test]
    fn agent_label_with_env_but_no_env_grant_is_refused() {
        let mut spec = sample_docker_spec();
        spec.Labels.insert(
            AGENT_LABEL.to_string(),
            r#"{"module_ref":"a.wasm","sandbox_env":{"K":"v"},"capabilities":{}}"#.to_string(),
        );
        let error = service_spec_to_state(&spec).unwrap_err();
        assert!(error.contains("env grant"), "{error}");

        // Omitted or null capabilities are no grants at the API, unlike
        // pre-v9 stored records.
        for label in [
            r#"{"module_ref":"a.wasm","sandbox_env":{"K":"v"}}"#,
            r#"{"module_ref":"a.wasm","sandbox_env":{"K":"v"},"capabilities":null}"#,
        ] {
            spec.Labels
                .insert(AGENT_LABEL.to_string(), label.to_string());
            let error = service_spec_to_state(&spec).unwrap_err();
            assert!(error.contains("env grant"), "{label}: {error}");
        }

        spec.Labels.insert(
            AGENT_LABEL.to_string(),
            r#"{"module_ref":"a.wasm","sandbox_env":{"K":"v"},"capabilities":{"grants":["env"]}}"#
                .to_string(),
        );
        assert!(service_spec_to_state(&spec).is_ok());
    }

    #[test]
    fn agent_label_with_an_invalid_directory_path_is_refused() {
        let mut spec = sample_docker_spec();
        for (dirs, expected) in [
            (r#"[{"host":"srv","guest":"/data"}]"#, "must be absolute"),
            (
                r#"[{"host":"/srv/../etc","guest":"/data"}]"#,
                "must be absolute",
            ),
            (
                r#"[{"host":"/srv/a","guest":"/data"},{"host":"/srv/b","guest":"/data/"}]"#,
                "more than once",
            ),
        ] {
            spec.Labels.insert(
                AGENT_LABEL.to_string(),
                format!(r#"{{"module_ref":"a.wasm","capabilities":{{"dirs":{dirs}}}}}"#),
            );
            let error = service_spec_to_state(&spec).unwrap_err();
            assert!(error.contains(expected), "{dirs}: {error}");
        }
    }

    #[test]
    fn agent_label_with_unknown_keys_is_refused() {
        let mut spec = sample_docker_spec();
        for label in [
            r#"{"module_ref":"a.wasm","capabilites":{"grants":["env"]}}"#,
            r#"{"module_ref":"a.wasm","capabilities":{"grant":["env"]}}"#,
            r#"{"module_ref":"a.wasm","capabilities":{"dirs":[{"host":"/srv","guest":"/d","rw":true}]}}"#,
        ] {
            spec.Labels
                .insert(AGENT_LABEL.to_string(), label.to_string());
            let error = service_spec_to_state(&spec).unwrap_err();
            assert!(error.contains("unknown field"), "{label}: {error}");
        }
    }

    /// Serde decodes a struct from a JSON array by position, which would skip
    /// the omitted-capabilities rule and grant `env` implicitly.
    const POSITIONAL_AGENT: &str = r#"["a.wasm",null,null,null,null,null,null,{"K":"v"},null]"#;

    #[test]
    fn agent_label_must_be_a_json_object() {
        let mut spec = sample_docker_spec();
        spec.Labels
            .insert(AGENT_LABEL.to_string(), POSITIONAL_AGENT.to_string());
        let error = service_spec_to_state(&spec).unwrap_err();
        assert!(error.contains("must be a JSON object"), "{error}");
    }

    #[test]
    fn agent_label_directory_grants_are_bounded() {
        let mut spec = sample_docker_spec();
        let many: Vec<_> = (0..=minga_state::types::AgentCapabilities::MAX_DIRS)
            .map(|i| serde_json::json!({"host": "/srv", "guest": format!("/d{i}")}))
            .collect();
        let long = format!(
            "/{}",
            "a".repeat(minga_state::types::AgentCapabilities::MAX_PATH_LEN)
        );
        for (dirs, expected) in [
            (serde_json::json!(many), "at most"),
            (
                serde_json::json!([{"host": long, "guest": "/d"}]),
                "at most",
            ),
            (
                serde_json::json!([{"host": "/srv", "guest": long}]),
                "at most",
            ),
        ] {
            spec.Labels.insert(
                AGENT_LABEL.to_string(),
                serde_json::json!({"module_ref": "a.wasm", "capabilities": {"dirs": dirs}})
                    .to_string(),
            );
            let error = service_spec_to_state(&spec).unwrap_err();
            assert!(error.contains(expected), "{error}");
        }
        let at_cap: Vec<_> = (0..minga_state::types::AgentCapabilities::MAX_DIRS)
            .map(|i| serde_json::json!({"host": "/srv", "guest": format!("/d{i}")}))
            .collect();
        spec.Labels.insert(
            AGENT_LABEL.to_string(),
            serde_json::json!({"module_ref": "a.wasm", "capabilities": {"dirs": at_cap}})
                .to_string(),
        );
        assert!(service_spec_to_state(&spec).is_ok());
    }

    #[test]
    fn docker_port_publish_mode_defaults_and_round_trips() {
        let mut spec = sample_docker_spec();
        spec.EndpointSpec.as_mut().unwrap().Ports[0].PublishMode = None;
        let ingress = service_spec_to_state(&spec).unwrap();
        assert_eq!(ingress.ports[0].mode, minga_state::types::PortMode::Ingress);
        let docker = service_to_docker(&ingress);
        assert_eq!(
            docker.Spec.EndpointSpec.unwrap().Ports[0]
                .PublishMode
                .as_deref(),
            Some("ingress")
        );

        spec.EndpointSpec.as_mut().unwrap().Ports[0].PublishMode = Some("host".into());
        let host = service_spec_to_state(&spec).unwrap();
        assert_eq!(host.ports[0].mode, minga_state::types::PortMode::Host);
        assert_eq!(
            service_to_docker(&host).Spec.EndpointSpec.unwrap().Ports[0]
                .PublishMode
                .as_deref(),
            Some("host")
        );

        spec.EndpointSpec.as_mut().unwrap().Ports[0].PublishMode = Some("unrecognized".into());
        assert!(service_spec_to_state(&spec).is_err());

        spec.EndpointSpec.as_mut().unwrap().Ports[0].PublishMode = None;
        spec.EndpointSpec.as_mut().unwrap().Ports[0].Protocol = "UDP".into();
        assert_eq!(
            service_spec_to_state(&spec).unwrap().ports[0].protocol,
            "udp"
        );
        spec.EndpointSpec.as_mut().unwrap().Ports[0].Protocol = "icmp".into();
        assert!(service_spec_to_state(&spec).is_err());
    }

    #[test]
    fn service_secret_references_reject_unsafe_targets_and_options() {
        let reference = |name: &str, mode: u32| models::SecretReference {
            SecretID: "declared".into(),
            SecretName: "declared".into(),
            File: Some(models::FileReference {
                Name: name.into(),
                UID: "0".into(),
                GID: "0".into(),
                Mode: mode,
            }),
        };
        for name in ["../escape", "/etc/passwd", ".", "", "bad\nname"] {
            let mut spec = sample_docker_spec();
            spec.TaskTemplate.ContainerSpec.as_mut().unwrap().Secrets =
                Some(vec![reference(name, 0)]);
            assert!(service_spec_to_state(&spec).is_err(), "accepted {name:?}");
        }
        // The Docker CLI default — mode 0444, uid/gid 0 — and an unset mode
        // (0) are both accepted, so `docker stack deploy` works unchanged.
        for mode in [0, 0o444] {
            let mut spec = sample_docker_spec();
            spec.TaskTemplate.ContainerSpec.as_mut().unwrap().Secrets =
                Some(vec![reference("safe", mode)]);
            let service = service_spec_to_state(&spec).unwrap();
            assert_eq!(service.secrets.len(), 1, "mode {mode:#o} refused");
            assert_eq!(service.secrets[0].target, "/run/secrets/safe");
        }
        // A mode the node does not mount is still refused, with the
        // requested values named.
        let mut spec = sample_docker_spec();
        spec.TaskTemplate.ContainerSpec.as_mut().unwrap().Secrets =
            Some(vec![reference("safe", 0o600)]);
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("unsupported UID/GID/Mode"), "{err}");
        assert!(err.contains("0o600"), "{err}");

        // A UID or GID other than 0 is still refused.
        for (uid, gid) in [("1", "0"), ("0", "1"), ("", "1000")] {
            let mut spec = sample_docker_spec();
            spec.TaskTemplate.ContainerSpec.as_mut().unwrap().Secrets =
                Some(vec![models::SecretReference {
                    SecretID: "declared".into(),
                    SecretName: "declared".into(),
                    File: Some(models::FileReference {
                        Name: "safe".into(),
                        UID: uid.into(),
                        GID: gid.into(),
                        Mode: 0o444,
                    }),
                }]);
            let err = service_spec_to_state(&spec).unwrap_err();
            assert!(err.contains("unsupported UID/GID/Mode"), "{err}");
        }

        let mut spec = sample_docker_spec();
        spec.TaskTemplate.ContainerSpec.as_mut().unwrap().Secrets =
            Some(vec![reference("same", 0), reference("same", 0)]);
        assert!(service_spec_to_state(&spec)
            .unwrap_err()
            .contains("duplicate secret mount"));
    }

    #[test]
    fn hardening_fields_are_refused_instead_of_dropped() {
        // Each field asks for isolation the OCI spec never applies; the
        // request must fail loudly instead of running without it.
        fn container(spec: &mut models::ServiceSpec) -> &mut models::ContainerSpec {
            spec.TaskTemplate.ContainerSpec.as_mut().unwrap()
        }

        let mut spec = sample_docker_spec();
        container(&mut spec).Privileges = Some(models::Privileges {
            CredentialSpec: Some(models::CredentialSpec {
                Config: Some("credentialspec.json".to_string()),
                File: None,
                Registry: None,
            }),
            SELinuxContext: None,
            Seccomp: None,
            AppArmor: None,
            NoNewPrivileges: None,
        });
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("Privileges"), "{err}");

        let mut spec = sample_docker_spec();
        container(&mut spec).Privileges = Some(models::Privileges {
            CredentialSpec: None,
            SELinuxContext: Some(models::SELinuxContext {
                Disable: None,
                User: Some("system_u".to_string()),
                Role: None,
                Type: None,
                Level: None,
            }),
            Seccomp: None,
            AppArmor: None,
            NoNewPrivileges: None,
        });
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("Privileges"), "{err}");

        let mut spec = sample_docker_spec();
        container(&mut spec).CapabilityDrop = Some(vec!["CAP_NET_RAWW".to_string()]);
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("CapabilityDrop"), "{err}");

        let mut spec = sample_docker_spec();
        container(&mut spec).Ulimits = Some(vec![models::Ulimit {
            Name: Some("nofile".to_string()),
            Soft: Some(1024),
            Hard: Some(2048),
        }]);
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("Ulimits"), "{err}");

        // A reservation is no limit, and no limit may exceed the node's.
        for (in_limits, pids) in [(false, 100), (true, 4097), (true, -1)] {
            let mut spec = sample_docker_spec();
            let resources = spec.TaskTemplate.Resources.as_mut().unwrap();
            let target = if in_limits {
                resources.Limits.as_mut().unwrap()
            } else {
                resources.Reservations = Some(models::ResourceSpec::default());
                resources.Reservations.as_mut().unwrap()
            };
            target.Pids = Some(pids);
            assert!(service_spec_to_state(&spec).is_err(), "{pids}");
        }

        // No-op values and fields already enforced by OCI stay accepted.
        let mut spec = sample_docker_spec();
        let container = container(&mut spec);
        container.ReadOnly = Some(false);
        container.CapabilityDrop = Some(vec![]);
        container.Ulimits = Some(vec![]);
        container.Privileges = Some(models::Privileges {
            CredentialSpec: Some(models::CredentialSpec {
                Config: Some(String::new()),
                File: Some(String::new()),
                Registry: Some(String::new()),
            }),
            SELinuxContext: Some(models::SELinuxContext {
                Disable: Some(false),
                User: Some(String::new()),
                Role: Some(String::new()),
                Type: Some(String::new()),
                Level: Some(String::new()),
            }),
            Seccomp: Some(models::SeccompOptions {
                Mode: Some(String::new()),
                Profile: Some(String::new()),
            }),
            AppArmor: Some(models::AppArmorOptions {
                Mode: Some(String::new()),
            }),
            NoNewPrivileges: Some(true),
        });
        spec.TaskTemplate
            .Resources
            .as_mut()
            .unwrap()
            .Limits
            .as_mut()
            .unwrap()
            .Pids = Some(0);
        assert!(service_spec_to_state(&spec).is_ok());
    }

    #[test]
    fn empty_privileges_and_unlimited_pids_json_are_noops() {
        let spec: models::ServiceSpec = serde_json::from_str(
            r#"{
                "Name": "web",
                "TaskTemplate": {
                    "ContainerSpec": {
                        "Image": "nginx:1.25",
                        "Privileges": {}
                    },
                    "Resources": {
                        "Limits": {"Pids": 0}
                    }
                }
            }"#,
        )
        .unwrap();
        assert!(service_spec_to_state(&spec).is_ok());
    }

    #[test]
    fn inactive_privilege_values_and_unlimited_pids_json_are_noops() {
        let spec: models::ServiceSpec = serde_json::from_str(
            r#"{
                "Name": "web",
                "TaskTemplate": {
                    "ContainerSpec": {
                        "Image": "nginx:1.25",
                        "Privileges": {
                            "CredentialSpec": {
                                "Config": "",
                                "File": "",
                                "Registry": ""
                            },
                            "SELinuxContext": {
                                "Disable": false,
                                "User": "",
                                "Role": "",
                                "Type": "",
                                "Level": ""
                            },
                            "Seccomp": {"Mode": "", "Profile": ""},
                            "AppArmor": {"Mode": ""},
                            "NoNewPrivileges": false
                        }
                    },
                    "Resources": {"Limits": {"Pids": 0}}
                }
            }"#,
        )
        .unwrap();
        assert!(service_spec_to_state(&spec).is_ok());
    }

    #[test]
    fn hardening_keys_in_json_are_captured_and_refused() {
        // CapabilityAdd/Ulimits were previously unmodelled: serde
        // dropped them before translation ever saw the request.
        let spec: models::ServiceSpec = serde_json::from_str(
            r#"{
                "Name": "web",
                "TaskTemplate": {
                    "ContainerSpec": {
                        "Image": "nginx:1.25",
                        "CapabilityAdd": ["CAP_NET_RAW"],
                        "Ulimits": [{"Name": "nofile", "Soft": 1024, "Hard": 2048}]
                    }
                }
            }"#,
        )
        .unwrap();
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(
            err.contains("Ulimits") || err.contains("CapabilityAdd"),
            "{err}"
        );
    }

    #[test]
    fn ulimits_key_in_json_is_captured_and_refused() {
        // The combined test above may error on CapabilityAdd first, so it
        // never proves the Ulimits key binds. A misnamed serde field here
        // would silently drop Ulimits again — the exact bug being fixed.
        let spec: models::ServiceSpec = serde_json::from_str(
            r#"{
                "Name": "web",
                "TaskTemplate": {
                    "ContainerSpec": {
                        "Image": "nginx:1.25",
                        "Ulimits": [{"Name": "nofile", "Soft": 1024, "Hard": 2048}]
                    }
                }
            }"#,
        )
        .unwrap();
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("Ulimits"), "{err}");
    }

    /// Translate a `ContainerSpec` JSON fragment; parsing from JSON proves the
    /// Docker key binds, so a misnamed serde field would fail these tests.
    fn translate_container_fields(fields: &str) -> Result<(), String> {
        let spec: models::ServiceSpec = serde_json::from_str(&format!(
            r#"{{"Name": "web", "TaskTemplate": {{"ContainerSpec": {{"Image": "nginx:1.25", {fields}}}}}}}"#
        ))
        .unwrap();
        service_spec_to_state(&spec).map(|_| ())
    }

    #[test]
    fn sysctls_are_refused() {
        let err =
            translate_container_fields(r#""Sysctls": {"net.ipv4.ip_forward": "0"}"#).unwrap_err();
        assert!(err.contains("Sysctls"), "{err}");
    }

    #[test]
    fn capability_add_is_refused() {
        let err = translate_container_fields(r#""CapabilityAdd": ["CAP_NET_ADMIN"]"#).unwrap_err();
        assert!(err.contains("CapabilityAdd"), "{err}");
    }

    #[test]
    fn init_true_is_refused() {
        let err = translate_container_fields(r#""Init": true"#).unwrap_err();
        assert!(err.contains("Init"), "{err}");
    }

    #[test]
    fn non_default_isolation_is_refused() {
        let err = translate_container_fields(r#""Isolation": "hyperv""#).unwrap_err();
        assert!(err.contains("Isolation"), "{err}");
    }

    #[test]
    fn groups_are_refused() {
        let err = translate_container_fields(r#""Groups": ["docker"]"#).unwrap_err();
        assert!(err.contains("Groups"), "{err}");
    }

    #[test]
    fn dns_config_is_refused() {
        for body in [
            r#""DNSConfig": {"Nameservers": ["1.1.1.1"]}"#,
            r#""DNSConfig": {"Search": ["example.com"]}"#,
            r#""DNSConfig": {"Options": ["ndots:1"]}"#,
        ] {
            let err = translate_container_fields(body).unwrap_err();
            assert!(err.contains("DNSConfig"), "{body}: {err}");
        }
    }

    #[test]
    fn dir_is_refused() {
        let err = translate_container_fields(r#""Dir": "/srv""#).unwrap_err();
        assert!(err.contains("Dir"), "{err}");
    }

    #[test]
    fn non_zero_oom_score_adj_is_refused() {
        for body in [r#""OomScoreAdj": 500"#, r#""OomScoreAdj": -500"#] {
            let err = translate_container_fields(body).unwrap_err();
            assert!(err.contains("OomScoreAdj"), "{body}: {err}");
        }
    }

    #[test]
    fn dropped_field_noops_are_accepted() {
        for body in [
            r#""Sysctls": {}"#,
            r#""CapabilityAdd": []"#,
            r#""Init": false"#,
            r#""Isolation": "default""#,
            r#""Isolation": """#,
            r#""Groups": []"#,
            r#""DNSConfig": {}"#,
            r#""DNSConfig": {"Nameservers": [], "Search": [], "Options": []}"#,
            r#""Dir": """#,
            r#""OomScoreAdj": 0"#,
        ] {
            assert!(translate_container_fields(body).is_ok(), "{body}");
        }
    }

    #[test]
    fn service_spec_rejects_excessive_replicas_without_truncation() {
        for replicas in [1001, u64::from(u32::MAX) + 1, u64::MAX] {
            for mode in [
                models::ServiceMode::Replicated { Replicas: replicas },
                models::ServiceMode::ReplicatedJob { Replicas: replicas },
            ] {
                let mut spec = sample_docker_spec();
                spec.Mode = Some(mode);
                assert!(
                    service_spec_to_state(&spec).is_err(),
                    "accepted replicas={replicas} in {:?}",
                    spec.Mode
                );
            }
        }
    }

    #[test]
    fn service_spec_preserves_supported_replica_counts_and_job_mode() {
        for replicas in [0, 1, 1000] {
            for is_job in [false, true] {
                let mut spec = sample_docker_spec();
                spec.Mode = Some(if is_job {
                    models::ServiceMode::ReplicatedJob { Replicas: replicas }
                } else {
                    models::ServiceMode::Replicated { Replicas: replicas }
                });
                let service = service_spec_to_state(&spec).unwrap();
                assert_eq!(u64::from(service.replicas), replicas);
                assert_eq!(service.mode, ServiceMode::Replicated);
                assert_eq!(service.is_job, is_job);
            }
        }
    }

    #[test]
    fn service_spec_to_state_basic() {
        let spec = sample_docker_spec();
        let svc = service_spec_to_state(&spec).unwrap();

        assert_eq!(svc.id, "mystack_web");
        assert_eq!(svc.name, "mystack_web");
        assert_eq!(svc.image, "nginx:1.25");
        assert_eq!(svc.replicas, 3);
        assert_eq!(svc.mode, ServiceMode::Replicated);
        assert_eq!(svc.env.get("FOO").unwrap(), "bar");
        assert_eq!(svc.env.get("EMPTY").unwrap(), "");
        assert_eq!(svc.env.get("MINGA_STACK").unwrap(), "mystack");
        assert!((svc.resources.cpus - 0.5).abs() < 0.001);
        assert_eq!(svc.resources.memory_bytes, 536_870_912);
        assert_eq!(svc.networks, vec!["mystack_default".to_string()]);
        assert_eq!(svc.ports.len(), 1);
        assert_eq!(svc.ports[0].target, 80);
        assert_eq!(svc.ports[0].published, Some(8080));
        assert_eq!(svc.ports[0].protocol, "tcp");
    }

    #[test]
    fn service_spec_to_state_global_mode() {
        let mut spec = sample_docker_spec();
        spec.Mode = Some(models::ServiceMode::Global {});
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.mode, ServiceMode::Global);
        assert_eq!(svc.replicas, 0);
    }

    #[test]
    fn service_spec_to_state_missing_name() {
        let spec = models::ServiceSpec {
            Name: None,
            ..Default::default()
        };
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("missing Name"));
    }

    #[test]
    fn service_spec_to_state_missing_container() {
        let spec = models::ServiceSpec {
            Name: Some("test".to_string()),
            TaskTemplate: models::TaskTemplate {
                ContainerSpec: None,
                ..Default::default()
            },
            ..Default::default()
        };
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("ContainerSpec is required"));
    }

    #[test]
    fn service_spec_to_state_missing_image() {
        let spec = models::ServiceSpec {
            Name: Some("test".to_string()),
            TaskTemplate: models::TaskTemplate {
                ContainerSpec: Some(models::ContainerSpec {
                    Image: String::new(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ..Default::default()
        };
        let err = service_spec_to_state(&spec).unwrap_err();
        assert!(err.contains("Image is required"));
    }

    #[test]
    fn a_relative_bind_source_is_refused_and_an_absolute_one_kept() {
        let mount = |kind: &str, source: &str| models::Mount {
            mount_type: kind.to_string(),
            Source: Some(source.to_string()),
            Target: "/etc/app.yaml".to_string(),
            ReadOnly: Some(true),
            BindOptions: None,
            VolumeOptions: None,
            TmpfsOptions: None,
        };
        let with = |m: models::Mount| {
            let mut spec = sample_docker_spec();
            spec.TaskTemplate.ContainerSpec.as_mut().unwrap().Mounts = vec![m];
            service_spec_to_state(&spec)
        };

        for relative in ["./docker/app.yaml", "docker/app.yaml", "../app.yaml"] {
            let err = with(mount("bind", relative)).unwrap_err();
            assert!(err.contains("is relative"), "{relative}: {err}");
        }
        let svc = with(mount("bind", "/srv/app/docker/app.yaml")).unwrap();
        assert_eq!(svc.mounts[0].source, "/srv/app/docker/app.yaml");
        // A named volume's source is a name, not a path.
        let svc = with(mount("volume", "shop_data")).unwrap();
        assert_eq!(svc.mounts[0].source, "shop_data");
    }

    #[test]
    fn service_spec_to_state_default_mode() {
        let mut spec = sample_docker_spec();
        spec.Mode = None;
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.replicas, 1);
        assert_eq!(svc.mode, ServiceMode::Replicated);
    }

    #[test]
    fn service_spec_to_state_restart_policy_defaults_and_rounding() {
        // Absent policy: Docker restarts on any exit.
        let mut spec = sample_docker_spec();
        spec.TaskTemplate.RestartPolicy = None;
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.restart_policy.condition, RestartCondition::Any);

        // A 500ms delay must not become "no delay".
        spec.TaskTemplate.RestartPolicy = Some(models::RestartPolicy {
            Condition: Some("on-failure".to_string()),
            Delay: Some(500_000_000),
            ..Default::default()
        });
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.restart_policy.condition, RestartCondition::OnFailure);
        assert_eq!(svc.restart_policy.delay_secs, 1);

        // #257: a window is carried as whole seconds, rounded up, and 0
        // means no window.
        spec.TaskTemplate.RestartPolicy = Some(models::RestartPolicy {
            Window: Some(90_000_000_000),
            ..Default::default()
        });
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.restart_policy.window_secs, Some(90));
        spec.TaskTemplate.RestartPolicy = Some(models::RestartPolicy {
            Window: Some(500_000_000),
            ..Default::default()
        });
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.restart_policy.window_secs, Some(1));
        spec.TaskTemplate.RestartPolicy = Some(models::RestartPolicy {
            Window: Some(0),
            ..Default::default()
        });
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.restart_policy.window_secs, None);
    }

    #[test]
    fn service_spec_to_state_no_ports() {
        let mut spec = sample_docker_spec();
        spec.EndpointSpec = None;
        let svc = service_spec_to_state(&spec).unwrap();
        assert!(svc.ports.is_empty());
    }

    /// A service with every field `minga deploy` can set, so a field the
    /// Docker spec cannot carry shows up as a difference below.
    fn fully_populated_service() -> Service {
        use minga_state::types::{Healthcheck, MountKind, PortMode, ServiceMount};
        Service {
            id: "stack_gpu".into(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "stack_gpu".into(),
            image: "registry.local/vllm:0.6.3".into(),
            replicas: 2,
            mode: ServiceMode::Replicated,
            is_job: false,
            constraints: vec!["node.labels.gpu == true".into()],
            env: HashMap::from([
                ("FOO".to_string(), "bar".to_string()),
                ("MINGA_STACK".to_string(), "stack".to_string()),
            ]),
            ports: vec![PortMapping {
                host_ip: None,
                target: 8000,
                published: Some(8000),
                protocol: "tcp".into(),
                mode: PortMode::Host,
            }],
            networks: vec!["stack_backplane".into()],
            resources: ResourceSpec {
                cpus: 4.0,
                memory_bytes: 24 << 30,
                gpus: 2,
            },
            agent: None,
            egress: None,
            restart_policy: RestartPolicy {
                condition: RestartCondition::OnFailure,
                delay_secs: 5,
                max_attempts: Some(3),
                window_secs: None,
            },
            secrets: vec![SecretRef::new("stack_key", "/run/secrets/key")],
            command: vec!["--port".into(), "8000".into()],
            entrypoint: vec!["/bin/serve".into()],
            labels: HashMap::from([
                (
                    "com.docker.stack.namespace".to_string(),
                    "stack".to_string(),
                ),
                ("tier".to_string(), "gpu".to_string()),
            ]),
            healthcheck: Some(Healthcheck {
                test: vec!["CMD".into(), "true".into()],
                interval_secs: Some(10),
                timeout_secs: Some(3),
                start_period_secs: Some(120),
                retries: Some(5),
            }),
            mounts: vec![ServiceMount {
                kind: MountKind::Bind,
                source: "/models".into(),
                target: "/models".into(),
                read_only: true,
            }],
            user: Some("1000:1000".into()),
            extra_hosts: vec![("db".into(), "10.0.0.5".into())],
            update: UpdatePolicy {
                parallelism: 2,
                order: UpdateOrder::StartFirst,
                delay_secs: 4,
                monitor_secs: 6,
                failure_action: FailureAction::Rollback,
            },
            rollback: Some(UpdatePolicy::default()),
            previous: None,
            stop_grace_period_secs: None,
            stop_signal: None,
            hardening: Default::default(),
        }
    }

    #[test]
    fn deploy_round_trip_keeps_every_field() {
        let svc = fully_populated_service();
        let back = service_spec_to_state(&service_to_docker(&svc).Spec).unwrap();
        assert_eq!(back, svc);
    }

    #[test]
    fn docker_service_create_entrypoint_runs_as_the_entrypoint() {
        // `docker service create --entrypoint /custom img a b` sends
        // Command=["/custom"], Args=["a","b"]: swarm runs Command as the
        // Entrypoint and Args as Cmd.
        let mut spec = sample_docker_spec();
        let container = spec.TaskTemplate.ContainerSpec.as_mut().unwrap();
        container.Command = vec!["/custom".into()];
        container.Args = vec!["a".into(), "b".into()];
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(svc.entrypoint, ["/custom"]);
        assert_eq!(svc.command, ["a", "b"]);

        let out = service_to_docker(&svc)
            .Spec
            .TaskTemplate
            .ContainerSpec
            .unwrap();
        assert_eq!(out.Command, ["/custom"]);
        assert_eq!(out.Args, ["a", "b"]);
    }

    #[test]
    fn gpus_ride_the_docker_spec_as_a_discrete_generic_resource() {
        let mut svc = fully_populated_service();
        svc.resources.gpus = 2;
        let reservations = service_to_docker(&svc)
            .Spec
            .TaskTemplate
            .Resources
            .unwrap()
            .Reservations
            .unwrap();
        let generic = reservations.GenericResources.unwrap();
        assert_eq!(generic.len(), 1);
        let discrete = generic[0].DiscreteResourceSpec.as_ref().unwrap();
        assert_eq!((discrete.Kind.as_str(), discrete.Value), ("gpu", 2));
    }

    #[test]
    fn generic_resources_the_state_cannot_hold_are_refused() {
        let generic = |kind: &str| {
            vec![models::GenericResource {
                NamedResourceSpec: None,
                DiscreteResourceSpec: Some(models::DiscreteGenericResource {
                    Kind: kind.into(),
                    Value: 1,
                }),
            }]
        };
        let refuse = |resources: models::Resources| {
            let mut spec = sample_docker_spec();
            spec.TaskTemplate.Resources = Some(resources);
            service_spec_to_state(&spec).unwrap_err()
        };
        let reserve = |generic| models::Resources {
            Limits: None,
            Reservations: Some(models::ResourceSpec {
                GenericResources: Some(generic),
                ..Default::default()
            }),
        };
        assert!(refuse(reserve(generic("fpga"))).contains("fpga"));
        let named = vec![models::GenericResource {
            NamedResourceSpec: Some(models::NamedGenericResource {
                Kind: "gpu".into(),
                Value: "GPU-0".into(),
            }),
            DiscreteResourceSpec: None,
        }];
        assert!(refuse(reserve(named)).contains("gpu"));
        let limit = models::Resources {
            Limits: Some(models::ResourceSpec {
                GenericResources: Some(generic("gpu")),
                ..Default::default()
            }),
            Reservations: None,
        };
        assert!(refuse(limit).contains("GenericResources"));
    }

    #[test]
    fn hardening_survives_the_docker_spec() {
        let mut svc = fully_populated_service();
        svc.agent = None;
        svc.hardening = Hardening {
            read_only: true,
            tmpfs: vec![
                TmpfsMount {
                    target: "/tmp".into(),
                    ..Default::default()
                },
                TmpfsMount {
                    target: "/run".into(),
                    size_bytes: Some(65_536),
                    mode: Some(0o755),
                },
            ],
            cap_drop: vec!["CAP_NET_RAW".into()],
            pids_limit: Some(200),
        };
        assert_eq!(docker_round_trip_check(&svc), Ok(()));
    }

    #[test]
    fn a_service_the_docker_spec_cannot_carry_is_refused_by_name() {
        assert_eq!(docker_round_trip_check(&fully_populated_service()), Ok(()));
        let mut svc = fully_populated_service();
        svc.extra_hosts = vec![("a b".into(), "10.0.0.1".into())];
        let err = docker_round_trip_check(&svc).unwrap_err();
        assert!(err.contains("extra_hosts"), "{err}");
    }

    #[test]
    fn a_port_host_address_survives_the_docker_spec() {
        for ip in ["127.0.0.1", "0.0.0.0", "::"] {
            let mut svc = fully_populated_service();
            svc.ports[0].host_ip = Some(ip.parse().unwrap());
            assert_eq!(docker_round_trip_check(&svc), Ok(()), "{ip}");
        }
    }

    #[test]
    fn a_port_host_address_no_node_can_publish_on_is_refused() {
        for raw in ["::1", "db.internal", "127.0.0.1/8"] {
            let mut spec = sample_docker_spec();
            spec.EndpointSpec.as_mut().unwrap().Ports[0].HostIP = Some(raw.into());
            let err = service_spec_to_state(&spec).unwrap_err();
            assert!(err.contains(raw), "{err}");
        }
    }

    #[test]
    fn service_roundtrip() {
        let spec = sample_docker_spec();
        let svc = service_spec_to_state(&spec).unwrap();
        let docker_svc = service_to_docker(&svc);

        assert_eq!(docker_svc.ID, svc.id);
        assert_eq!(docker_svc.Spec.Name.as_deref(), Some(svc.name.as_str()));
        assert_eq!(
            docker_svc
                .Spec
                .TaskTemplate
                .ContainerSpec
                .as_ref()
                .unwrap()
                .Image,
            svc.image
        );
        assert_eq!(
            docker_svc
                .Spec
                .Labels
                .get("com.docker.stack.namespace")
                .unwrap(),
            "mystack"
        );
        match docker_svc.Spec.Mode {
            Some(models::ServiceMode::Replicated { Replicas }) => {
                assert_eq!(Replicas, 3);
            }
            _ => panic!("expected Replicated"),
        }
    }
    #[test]
    fn replicated_job_mode_is_preserved_for_tenant_quota_accounting() {
        let mut spec = sample_docker_spec();
        spec.Mode = Some(models::ServiceMode::ReplicatedJob { Replicas: 4 });
        let state = service_spec_to_state(&spec).unwrap();
        assert!(state.is_job);
        assert_eq!(state.replicas, 4);
        assert!(matches!(
            service_to_docker(&state).Spec.Mode,
            Some(models::ServiceMode::ReplicatedJob { Replicas: 4 })
        ));
    }

    #[test]
    fn egress_policy_survives_the_docker_api_round_trip_and_is_validated() {
        let svc = Service {
            id: "web".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "web".to_string(),
            image: "nginx".to_string(),
            replicas: 1,
            mode: ServiceMode::Replicated,
            is_job: false,
            constraints: vec![],
            env: HashMap::new(),
            ports: vec![],
            networks: vec![],
            resources: ResourceSpec::default(),
            agent: None,
            egress: None,
            restart_policy: Default::default(),
            secrets: vec![],
            command: vec![],
            entrypoint: vec![],
            labels: HashMap::new(),
            healthcheck: None,
            mounts: vec![],
            user: Some("0".to_string()),
            update: UpdatePolicy {
                parallelism: 2,
                order: UpdateOrder::StartFirst,
                ..Default::default()
            },
            rollback: None,
            previous: None,
            stop_grace_period_secs: None,
            stop_signal: None,
            hardening: Default::default(),
            extra_hosts: vec![
                ("db".to_string(), "10.0.0.5".to_string()),
                (
                    "host.docker.internal".to_string(),
                    "host-gateway".to_string(),
                ),
            ],
        };
        use minga_state::types::{EgressAuth, EgressPolicy, EgressRoute};
        let mut svc = svc;
        svc.egress = Some(EgressPolicy {
            required: true,
            routes: vec![EgressRoute {
                name: "primary".into(),
                upstream_url: "https://api.example".into(),
                auth: Some(EgressAuth::Bearer {
                    secret: "key".into(),
                }),
                fallback: vec![],
                input_price_micros_per_million: None,
                output_price_micros_per_million: None,
            }],
            models: vec![],
        });
        let docker = service_to_docker(&svc);
        let back = service_spec_to_state(&docker.Spec).unwrap();
        assert_eq!(back.egress, svc.egress);
        assert!(!back.labels.contains_key(EGRESS_LABEL));
        assert_eq!(
            back.labels
                .get(minga_state::types::REQUIRED_EGRESS_LABEL)
                .map(String::as_str),
            Some("true")
        );

        let mut long = svc.clone();
        long.egress.as_mut().unwrap().routes[0].name = "r".repeat(257);
        assert!(service_spec_to_state(&service_to_docker(&long).Spec).is_err());
        let mut spec = service_to_docker(&svc).Spec;
        spec.Labels
            .insert(EGRESS_LABEL.into(), r#"{"required":true,"extra":1}"#.into());
        assert!(service_spec_to_state(&spec).is_err(), "unknown keys fail");
        let mut agent = svc.clone();
        agent.agent = Some(Box::new(minga_state::types::AgentSpec::default()));
        let err = service_spec_to_state(&service_to_docker(&agent).Spec).unwrap_err();
        assert!(
            err.contains(minga_state::types::AGENT_EGRESS_UNSUPPORTED),
            "{err}"
        );
    }

    #[test]
    fn user_and_update_policy_survive_the_docker_api_round_trip() {
        let svc = Service {
            id: "web".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "web".to_string(),
            image: "nginx".to_string(),
            replicas: 1,
            mode: ServiceMode::Replicated,
            is_job: false,
            constraints: vec![],
            env: HashMap::new(),
            ports: vec![],
            networks: vec![],
            resources: ResourceSpec::default(),
            agent: None,
            egress: None,
            restart_policy: Default::default(),
            secrets: vec![],
            command: vec![],
            entrypoint: vec![],
            labels: HashMap::new(),
            healthcheck: None,
            mounts: vec![],
            user: Some("0".to_string()),
            update: UpdatePolicy {
                parallelism: 2,
                order: UpdateOrder::StartFirst,
                ..Default::default()
            },
            rollback: None,
            previous: None,
            stop_grace_period_secs: None,
            stop_signal: None,
            hardening: Default::default(),
            extra_hosts: vec![
                ("db".to_string(), "10.0.0.5".to_string()),
                (
                    "host.docker.internal".to_string(),
                    "host-gateway".to_string(),
                ),
            ],
        };
        let docker = service_to_docker(&svc);
        let hosts = &docker
            .Spec
            .TaskTemplate
            .ContainerSpec
            .as_ref()
            .unwrap()
            .Hosts;
        assert_eq!(hosts, &["10.0.0.5 db", "host-gateway host.docker.internal"]);
        let back = service_spec_to_state(&docker.Spec).unwrap();
        assert_eq!(back.extra_hosts, svc.extra_hosts);
        assert_eq!(back.user, svc.user);
        assert_eq!(back.update, svc.update);

        // Names resolve on the node, so they round-trip; malformed values don't.
        let named = Service {
            user: Some("nginx:www-data".to_string()),
            ..svc.clone()
        };
        let back = service_spec_to_state(&service_to_docker(&named).Spec).unwrap();
        assert_eq!(back.user, named.user);
        let malformed = Service {
            user: Some("nginx:".to_string()),
            ..svc
        };
        assert!(service_spec_to_state(&service_to_docker(&malformed).Spec).is_err());
    }

    #[test]
    fn host_entries_take_aliases_and_reject_a_bare_ip() {
        let mut spec = sample_docker_spec();
        let container = spec.TaskTemplate.ContainerSpec.as_mut().unwrap();
        container.Hosts = vec!["10.0.0.5 db db.local".to_string()];
        let svc = service_spec_to_state(&spec).unwrap();
        assert_eq!(
            svc.extra_hosts,
            [("db", "10.0.0.5"), ("db.local", "10.0.0.5")].map(|(h, i)| (h.into(), i.into()))
        );
        spec.TaskTemplate.ContainerSpec.as_mut().unwrap().Hosts = vec!["10.0.0.5".to_string()];
        let error = service_spec_to_state(&spec).unwrap_err();
        assert!(error.contains("IP hostname"), "{error}");
    }

    #[test]
    fn service_to_docker_env_excludes_minga_stack() {
        let svc = Service {
            id: "test".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "test".to_string(),
            image: "nginx".to_string(),
            replicas: 1,
            mode: ServiceMode::Replicated,
            is_job: false,
            constraints: vec![],
            env: {
                let mut e = HashMap::new();
                e.insert("FOO".to_string(), "bar".to_string());
                e.insert("MINGA_STACK".to_string(), "mystack".to_string());
                e
            },
            ports: vec![],
            networks: vec![],
            resources: ResourceSpec::default(),
            agent: None,
            egress: None,
            restart_policy: Default::default(),
            secrets: vec![],
            command: vec![],
            entrypoint: vec![],
            labels: HashMap::new(),
            healthcheck: None,
            mounts: vec![],
            user: None,
            update: Default::default(),
            rollback: None,
            previous: None,
            stop_grace_period_secs: None,
            stop_signal: None,
            hardening: Default::default(),
            extra_hosts: vec![],
        };
        let docker = service_to_docker(&svc);
        let env = &docker.Spec.TaskTemplate.ContainerSpec.as_ref().unwrap().Env;
        assert!(env.contains(&"FOO=bar".to_string()));
        assert!(!env.iter().any(|e| e.starts_with("MINGA_STACK")));
    }

    #[test]
    fn node_to_docker_leader() {
        let node = ClusterNode {
            id: 1,
            address: "10.0.0.1:50051".to_string(),
            labels: HashMap::new(),
            status: MingaNodeStatus::Active,
            capacity: ResourceSpec {
                cpus: 8.0,
                memory_bytes: 32 * 1024 * 1024 * 1024,
                gpus: 1,
            },
            wg_public_key: None,
            wg_endpoint: None,
            overlay_ip: None,
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            last_seen_unix: None,
            role: Default::default(),
            reserved_ports: Vec::new(),
            nats_user_public_key: None,
        };
        let docker = node_to_docker(&node, true);
        assert_eq!(docker.ID, "1");
        assert_eq!(docker.Spec.Role, "manager");
        assert_eq!(docker.Status.State, "ready");
        assert_eq!(docker.ManagerStatus.as_ref().unwrap().Leader, Some(true)); // Option<bool> comparison is fine
        assert_eq!(docker.Description.Resources.NanoCPUs, Some(8_000_000_000));
    }

    #[test]
    fn node_to_docker_worker() {
        let node = ClusterNode {
            id: 2,
            address: "10.0.0.2:50051".to_string(),
            labels: HashMap::new(),
            status: MingaNodeStatus::Active,
            capacity: ResourceSpec::default(),
            wg_public_key: None,
            wg_endpoint: None,
            overlay_ip: None,
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            last_seen_unix: None,
            role: Default::default(),
            reserved_ports: Vec::new(),
            nats_user_public_key: None,
        };
        let docker = node_to_docker(&node, false);
        assert_eq!(docker.Spec.Role, "worker");
        assert!(docker.ManagerStatus.is_none());
    }

    #[test]
    fn node_to_docker_draining() {
        let node = ClusterNode {
            id: 3,
            address: "10.0.0.3:50051".to_string(),
            labels: HashMap::new(),
            status: MingaNodeStatus::Draining,
            capacity: ResourceSpec::default(),
            wg_public_key: None,
            wg_endpoint: None,
            overlay_ip: None,
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            last_seen_unix: None,
            role: Default::default(),
            reserved_ports: Vec::new(),
            nats_user_public_key: None,
        };
        let docker = node_to_docker(&node, false);
        assert_eq!(docker.Status.State, "down");
    }

    #[test]
    fn task_to_docker_running() {
        let task = Task {
            id: "svc1.1.abcd1234".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            service_id: "svc1".to_string(),
            node_id: 1,
            state: TaskState::Running,
            spec: TaskSpec {
                image: "nginx:latest".to_string(),
                env: HashMap::new(),
                ports: vec![],
                resources: ResourceSpec::default(),
                ..Default::default()
            },
            restarts: 0,
            running_since_unix: None,
            last_error: None,
            last_exit_code: None,
        };
        let docker = task_to_docker(&task, None, &[]);
        assert_eq!(docker.ID, "svc1.1.abcd1234");
        assert_eq!(docker.ServiceID, "svc1");
        assert_eq!(docker.NodeID, "1");
        assert_eq!(docker.Status.State, "running");
        assert_eq!(docker.DesiredState, "running");
        assert_eq!(docker.Slot, Some(1));
    }

    #[test]
    fn task_to_docker_pending() {
        let task = Task {
            id: "svc1.1.abcd1234".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            service_id: "svc1".to_string(),
            node_id: 1,
            state: TaskState::Pending,
            spec: TaskSpec {
                image: "nginx".to_string(),
                env: HashMap::new(),
                ports: vec![],
                resources: ResourceSpec::default(),
                ..Default::default()
            },
            restarts: 0,
            running_since_unix: None,
            last_error: None,
            last_exit_code: None,
        };
        let docker = task_to_docker(&task, None, &[]);
        assert_eq!(docker.Status.State, "pending");
        assert_eq!(docker.DesiredState, "running");
    }

    #[test]
    fn task_to_docker_failed() {
        let task = Task {
            id: "svc1.2.abcd1234".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            service_id: "svc1".to_string(),
            node_id: 2,
            state: TaskState::Failed,
            spec: TaskSpec {
                image: "nginx".to_string(),
                env: HashMap::new(),
                ports: vec![],
                resources: ResourceSpec::default(),
                ..Default::default()
            },
            restarts: 0,
            running_since_unix: None,
            last_error: None,
            last_exit_code: None,
        };
        let docker = task_to_docker(&task, None, &[]);
        assert_eq!(docker.Status.State, "failed");
        assert_eq!(docker.DesiredState, "shutdown");
    }

    fn task_in(state: TaskState, error: Option<&str>, code: Option<i32>) -> Task {
        Task {
            id: "svc1.1.abcd1234".to_string(),
            service_id: "svc1".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            node_id: 1,
            state,
            spec: TaskSpec::default(),
            restarts: 1,
            running_since_unix: None,
            last_error: error.map(String::from),
            last_exit_code: code,
        }
    }

    #[test]
    fn a_failed_task_reports_its_reason_and_exit_code() {
        let task = task_in(TaskState::Assigned, None, None);
        let actual = TaskStatusReport {
            task_id: task.id.clone(),
            node_id: task.node_id,
            state: TaskActualState::Failed,
            container_id: None,
            observed_at: 1,
            restarts: 1,
            last_error: Some("exited with code 1".to_string()),
            last_exit_code: Some(1),
            running_since_unix: None,
        };
        let docker = task_to_docker(&task, Some(&actual), &[]);
        let status = docker.Status;
        assert_eq!(status.State, "failed");
        assert_eq!(status.Message.as_deref(), Some("exited with code 1"));
        assert_eq!(status.Err.as_deref(), Some("exited with code 1"));
        assert_eq!(status.ContainerStatus.unwrap().ExitCode, Some(1));
        assert_eq!(docker.MingaRestarts, Some(1));
        assert_eq!(docker.DesiredState, "running");
    }

    #[test]
    fn a_task_that_failed_to_start_has_an_error_but_no_exit_code() {
        let error = "failed to start container: image pull failed";
        let task = task_in(TaskState::Starting, Some(error), None);
        let status = task_to_docker(&task, None, &[]).Status;
        assert_eq!(status.Message.as_deref(), Some("starting"));
        assert_eq!(status.Err.as_deref(), Some(error));
        assert!(status.ContainerStatus.is_none());
    }

    #[test]
    fn a_healthy_task_has_a_message_and_no_error_on_the_wire() {
        let task = task_in(TaskState::Running, None, None);
        let json = serde_json::to_value(task_to_docker(&task, None, &[]).Status).unwrap();
        assert_eq!(json["Message"], "started");
        assert!(json.get("Err").is_none() && json.get("ContainerStatus").is_none());
    }

    #[test]
    fn network_to_docker_with_subnet() {
        let net = Network {
            id: "mystack_default".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "mystack_default".to_string(),
            driver: "overlay".to_string(),
            attachable: true,
            subnet: Some("10.100.0.0/24".to_string()),
            wg_port: None,
            labels: Default::default(),
        };
        let docker = network_to_docker(&net);
        assert_eq!(docker.Name, "mystack_default");
        assert_eq!(docker.Driver, "overlay");
        assert_eq!(docker.IPAM.Config.len(), 1);
        assert_eq!(
            docker.IPAM.Config[0].Subnet.as_deref(),
            Some("10.100.0.0/24")
        );
    }

    #[test]
    fn network_to_docker_without_subnet() {
        let net = Network {
            id: "default".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "default".to_string(),
            driver: "bridge".to_string(),
            attachable: false,
            subnet: None,
            wg_port: None,
            labels: Default::default(),
        };
        let docker = network_to_docker(&net);
        assert!(docker.IPAM.Config.is_empty());
    }

    #[test]
    fn network_create_to_state_translation() {
        let req = models::NetworkCreateRequest {
            Name: "mystack_default".to_string(),
            Driver: Some("overlay".to_string()),
            IPAM: Some(models::IPAM {
                Driver: Some("default".to_string()),
                Config: vec![models::IPAMConfig {
                    Subnet: Some("10.100.0.0/24".to_string()),
                    ..Default::default()
                }],
                Options: HashMap::new(),
            }),
            Attachable: Some(true),
            ..Default::default()
        };
        let net = network_create_to_state(&req);
        assert_eq!(net.id, "mystack_default");
        assert_eq!(net.driver, "overlay");
        assert_eq!(net.subnet.as_deref(), Some("10.100.0.0/24"));
        assert!(net.attachable);
    }

    #[test]
    fn network_create_to_state_defaults_translation() {
        let req = models::NetworkCreateRequest {
            Name: "mynet".to_string(),
            ..Default::default()
        };
        let net = network_create_to_state(&req);
        assert_eq!(net.driver, "overlay");
        assert!(net.attachable);
        assert!(net.subnet.is_none());
    }

    #[test]
    fn secret_spec_to_state_translation() {
        let spec = models::SecretSpec {
            Name: "my_secret".to_string(),
            Data: "c2VjcmV0".to_string(),
            ..Default::default()
        };
        let secret = secret_spec_to_state(&spec);
        assert_eq!(secret.id, "my_secret");
        assert_eq!(secret.name, "my_secret");
    }

    #[test]
    fn config_spec_to_state_translation() {
        let spec = models::ConfigSpec {
            Name: "my_config".to_string(),
            Data: "ZGF0YQ==".to_string(),
            ..Default::default()
        };
        let config = config_spec_to_state(&spec);
        assert_eq!(config.id, "my_config");
        assert_eq!(config.name, "my_config");
    }

    #[test]
    fn secret_to_docker_translation() {
        let secret = MingaSecret {
            id: "sec1".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "db_password".to_string(),
            labels: Default::default(),
        };
        let docker = secret_to_docker(&secret);
        assert_eq!(docker.ID, "sec1");
        assert_eq!(docker.Spec.Name, "db_password");
    }

    #[test]
    fn config_to_docker_translation() {
        let config = MingaConfig {
            id: "cfg1".to_string(),
            tenant_id: DEFAULT_TENANT_ID.to_owned(),
            name: "nginx_conf".to_string(),
            labels: Default::default(),
        };
        let docker = config_to_docker(&config);
        assert_eq!(docker.ID, "cfg1");
        assert_eq!(docker.Spec.Name, "nginx_conf");
    }

    #[test]
    fn system_info_basic() {
        let stats = ClusterStats {
            node_id: 1,
            node_addr: "10.0.0.1:50051".to_string(),
            is_leader: true,
            total_nodes: 3,
            manager_count: 1,
            running_tasks: 5,
            total_tasks: 10,
            services_count: 4,
        };
        let info = system_info(&stats);
        assert_eq!(info.ID, format!("MING:{:024X}", 1u64));
        assert_eq!(info.Swarm.NodeID, "1");
        assert_eq!(info.Swarm.LocalNodeState, "active");
        assert!(info.Swarm.ControlAvailable);
        assert_eq!(info.Swarm.Nodes, Some(3));
        assert_eq!(info.Swarm.Managers, Some(1));
        assert_eq!(info.Containers, Some(10));
        assert_eq!(info.ContainersRunning, Some(5));
        assert!(info.Swarm.Cluster.is_some());
    }

    #[test]
    fn version_info_basic() {
        let v = version_info();
        assert_eq!(v.ApiVersion, "1.41");
        assert_eq!(v.MinAPIVersion, "1.24");
        assert_eq!(v.Platform.Name, "Minga");
        assert_eq!(v.Components.len(), 1);
        assert_eq!(v.Components[0].Name, "Engine");
    }
}
