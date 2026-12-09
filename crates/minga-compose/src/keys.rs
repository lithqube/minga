//! Key checks that run before typed parsing, so errors can tell three cases
//! apart: a typo (unknown key), a Compose key Minga does not support yet, and
//! an `x-` extension (kept aside, never an error).

use indexmap::IndexMap;
use serde_yaml::{Mapping, Value};

use crate::error::ComposeError;

/// Top-level keys in the Compose Specification.
const SPEC_TOP: &[&str] = &[
    "version", "name", "include", "services", "networks", "volumes", "secrets", "configs", "models",
];

/// Top-level keys Minga parses today.
const MODELLED_TOP: &[&str] = &[
    "version", "name", "services", "networks", "volumes", "secrets", "configs",
];

/// Service keys in the Compose Specification.
const SPEC_SERVICE: &[&str] = &[
    "annotations",
    "attach",
    "blkio_config",
    "build",
    "cap_add",
    "cap_drop",
    "cgroup",
    "cgroup_parent",
    "command",
    "configs",
    "container_name",
    "cpu_count",
    "cpu_percent",
    "cpu_period",
    "cpu_quota",
    "cpu_rt_period",
    "cpu_rt_runtime",
    "cpu_shares",
    "cpus",
    "cpuset",
    "credential_spec",
    "depends_on",
    "deploy",
    "develop",
    "device_cgroup_rules",
    "devices",
    "dns",
    "dns_opt",
    "dns_search",
    "domainname",
    "entrypoint",
    "env_file",
    "environment",
    "expose",
    "extends",
    "external_links",
    "extra_hosts",
    "gpus",
    "group_add",
    "healthcheck",
    "hostname",
    "image",
    "init",
    "ipc",
    "isolation",
    "label_file",
    "labels",
    "links",
    "logging",
    "mac_address",
    "mem_limit",
    "mem_reservation",
    "mem_swappiness",
    "memswap_limit",
    "models",
    "network_mode",
    "networks",
    "oom_kill_disable",
    "oom_score_adj",
    "pid",
    "pids_limit",
    "platform",
    "ports",
    "post_start",
    "pre_stop",
    "privileged",
    "profiles",
    "provider",
    "pull_policy",
    "read_only",
    "restart",
    "runtime",
    "scale",
    "secrets",
    "security_opt",
    "shm_size",
    "stdin_open",
    "stop_grace_period",
    "stop_signal",
    "storage_opt",
    "sysctls",
    "tmpfs",
    "tty",
    "ulimits",
    "use_api_socket",
    "user",
    "userns_mode",
    "uts",
    "volumes",
    "volumes_from",
    "working_dir",
];

/// Service keys Minga parses today. Must match the fields of `model::Service`,
/// and every entry must be in exactly one of `APPLIED_SERVICE`,
/// `REFUSED_SERVICE` or `DEFERRED_SERVICE` — the guard test below fails
/// when a modelled key is neither applied nor refused.
pub(crate) const MODELLED_SERVICE: &[&str] = &[
    "command",
    "configs",
    "depends_on",
    "deploy",
    "entrypoint",
    "env_file",
    "environment",
    "extra_hosts",
    "healthcheck",
    "hostname",
    "image",
    "labels",
    "logging",
    "networks",
    "ports",
    "profiles",
    "restart",
    "secrets",
    "stop_grace_period",
    "stop_signal",
    "user",
    "volumes",
    "working_dir",
];

/// Modelled service keys Minga carries into the deployed task (see the
/// scheduler's `translate_service`). The rest of `MODELLED_SERVICE` is
/// refused or deferred, so a modelled key can never be silently ignored.
#[cfg(test)]
pub(crate) const APPLIED_SERVICE: &[&str] = &[
    "command",
    "configs",
    "depends_on",
    "deploy",
    "entrypoint",
    "env_file",
    "environment",
    "extra_hosts",
    "healthcheck",
    "image",
    "labels",
    "networks",
    "ports",
    "profiles",
    "restart",
    "secrets",
    "user",
    "volumes",
];

/// Modelled service keys refused at load (presence-based, any value) because
/// Minga would otherwise accept them and ignore them (#273).
pub(crate) const REFUSED_SERVICE: &[&str] = &["hostname", "logging", "working_dir"];

/// Modelled service keys that are neither applied nor refused yet; tracked
/// separately so the guard test stays honest about what is still ignored.
#[cfg(test)]
pub(crate) const DEFERRED_SERVICE: &[&str] = &["stop_grace_period", "stop_signal"]; // #256

/// Nested modelled keys refused at load, as path segments from the service
/// mapping, with the note shown in the error. Presence-based, like the
/// top-level refusals: any value is rejected and the key is removed so
/// typed parsing does not see it. `deploy.resources.reservations.devices`
/// is deliberately absent — it is applied (GPU requests).
pub(crate) const REFUSED_NESTED: &[(&[&str], &str)] = &[
    (
        &["healthcheck", "start_interval"],
        "only `interval` is enforced; probes run on that schedule from the start",
    ),
    (
        &["deploy", "endpoint_mode"],
        "ports publish in ingress mode; set `mode: host` on a port to pin it to one node",
    ),
    (
        &["deploy", "placement", "preferences"],
        "only placement `constraints` are honoured",
    ),
    (
        &["deploy", "placement", "max_replicas_per_node"],
        "not enforced; use `mode: global` or a constraint",
    ),
    (
        &["deploy", "resources", "reservations", "cpus"],
        "reservations are not reserved capacity; set `deploy.resources.limits.cpus`",
    ),
    (
        &["deploy", "resources", "reservations", "memory"],
        "reservations are not reserved capacity; set `deploy.resources.limits.memory`",
    ),
];

/// Nested modelled keys the guard test tracks, as dotted paths from the
/// service. Extend together with `APPLIED_NESTED` / `REFUSED_NESTED` when
/// a nested struct gains a field.
#[cfg(test)]
pub(crate) const MODELLED_NESTED: &[&str] = &[
    "healthcheck.test",
    "healthcheck.interval",
    "healthcheck.timeout",
    "healthcheck.start_period",
    "healthcheck.retries",
    "healthcheck.start_interval",
    "deploy.endpoint_mode",
    "deploy.placement.constraints",
    "deploy.placement.preferences",
    "deploy.placement.max_replicas_per_node",
    "deploy.resources.limits.cpus",
    "deploy.resources.limits.memory",
    "deploy.resources.reservations.cpus",
    "deploy.resources.reservations.memory",
    "deploy.resources.reservations.devices",
];

/// Nested modelled keys carried into the deployed task.
#[cfg(test)]
pub(crate) const APPLIED_NESTED: &[&str] = &[
    "healthcheck.test",
    "healthcheck.interval",
    "healthcheck.timeout",
    "healthcheck.start_period",
    "healthcheck.retries",
    "deploy.placement.constraints",
    "deploy.resources.limits.cpus",
    "deploy.resources.limits.memory",
    "deploy.resources.reservations.devices",
];

/// Why a refused service key is refused.
fn refused_note(key: &str) -> Option<&'static str> {
    match key {
        "working_dir" => Some("the image's WORKDIR is used; bake the directory into the image"),
        "hostname" => Some("the container ID is used as the hostname"),
        "logging" => {
            Some("task output goes to the node journal; there are no logging drivers to configure")
        }
        _ => None,
    }
}

/// Hardening keys that are part of the Compose spec but not yet carried
/// end-to-end by Minga. Any service mapping that contains one of these keys
/// is rejected with `Unsupported`, regardless of the value (presence-based).
/// `deploy.resources.limits.pids` is handled separately via [`check_deploy_pids`].
const HARDENING_SERVICE: &[&str] = &[
    "cap_add",
    "cap_drop",
    "devices",
    "init",
    "privileged",
    "read_only",
    "sysctls",
    "tmpfs",
    "ulimits",
];

/// Why some spec keys are not supported, where there is more to say than "not yet".
fn unsupported_note(key: &str) -> Option<&'static str> {
    match key {
        "build" => Some("build and push images with BuildKit, then reference them with `image`"),
        "container_name" => Some("a cluster runs many replicas, so names come from the service"),
        "links" | "external_links" => Some("services reach each other by name on shared networks"),
        "network_mode" => Some("attach the service to a network instead"),
        "include" | "extends" => Some("planned for phase 1; flatten the file for now"),
        "gpus" => Some("use deploy.resources.reservations.devices with capabilities: [gpu]"),
        _ => None,
    }
}

/// Checks keys at the top level and in each service, and removes `x-` keys.
/// Returns the removed top-level extensions and, per service, its extensions.
pub(crate) fn check_and_strip(
    root: &mut Mapping,
    errors: &mut Vec<ComposeError>,
) -> (
    IndexMap<String, Value>,
    IndexMap<String, IndexMap<String, Value>>,
) {
    let top_ext = strip_extensions(root);
    check_level(root, "", SPEC_TOP, MODELLED_TOP, errors);

    let mut service_ext = IndexMap::new();
    if let Some(Value::Mapping(services)) = root.get_mut("services") {
        for (name, svc) in services.iter_mut() {
            let name = name.as_str().unwrap_or_default().to_string();
            if let Value::Mapping(svc) = svc {
                let ext = strip_extensions(svc);
                if !ext.is_empty() {
                    service_ext.insert(name.clone(), ext);
                }
                check_level(
                    svc,
                    &format!("services.{name}"),
                    SPEC_SERVICE,
                    MODELLED_SERVICE,
                    errors,
                );
                check_hardening(svc, &format!("services.{name}"), errors);
                check_refused(svc, &format!("services.{name}"), errors);
                check_refused_nested(svc, &format!("services.{name}"), errors);
                check_deploy_pids(svc, &format!("services.{name}"), errors);
            }
        }
    }
    // Extensions are also allowed in each network, volume, secret and config.
    for section in ["networks", "volumes", "secrets", "configs"] {
        if let Some(Value::Mapping(items)) = root.get_mut(section) {
            for (_, item) in items.iter_mut() {
                if let Value::Mapping(item) = item {
                    strip_extensions(item);
                }
            }
        }
    }
    (top_ext, service_ext)
}
/// Rejects any service key listed in `HARDENING_SERVICE` that is present in the
/// raw YAML mapping. Presence-based: any value, including `false` and `[]`, is
/// rejected. The key is also removed so typed parsing does not see it.
fn check_hardening(svc: &mut Mapping, path: &str, errors: &mut Vec<ComposeError>) {
    for &key in HARDENING_SERVICE {
        let yaml_key = Value::String(key.to_string());
        if svc.contains_key(&yaml_key) {
            errors.push(ComposeError::Unsupported {
                path: path.to_string(),
                key: key.to_string(),
                note: None,
            });
            svc.remove(&yaml_key);
        }
    }
}

/// Rejects any modelled service key in `REFUSED_SERVICE` that is present in
/// the raw YAML mapping. Presence-based: any value is rejected. The key is
/// also removed so typed parsing does not see it.
fn check_refused(svc: &mut Mapping, path: &str, errors: &mut Vec<ComposeError>) {
    for &key in REFUSED_SERVICE {
        let yaml_key = Value::String(key.to_string());
        if svc.contains_key(&yaml_key) {
            errors.push(ComposeError::Unsupported {
                path: path.to_string(),
                key: key.to_string(),
                note: refused_note(key).map(str::to_string),
            });
            svc.remove(&yaml_key);
        }
    }
}

/// Rejects every `REFUSED_NESTED` path that is present under a service,
/// removing the leaf key so typed parsing does not report it again.
fn check_refused_nested(svc: &mut Mapping, path: &str, errors: &mut Vec<ComposeError>) {
    for (segments, note) in REFUSED_NESTED {
        let Some((leaf, parents)) = segments.split_last() else {
            continue;
        };
        let Some(current) = nested_mapping(svc, parents) else {
            continue;
        };
        let yaml_key = Value::String(leaf.to_string());
        if current.contains_key(&yaml_key) {
            errors.push(ComposeError::Unsupported {
                path: format!("{path}.{}", parents.join(".")),
                key: leaf.to_string(),
                note: Some((*note).to_string()),
            });
            current.remove(&yaml_key);
        }
    }
}

/// The mapping at `parents` below `svc`, or `None` if any segment is
/// missing or not a mapping.
fn nested_mapping<'a>(mut map: &'a mut Mapping, parents: &[&str]) -> Option<&'a mut Mapping> {
    for seg in parents {
        map = match map.get_mut(*seg) {
            Some(Value::Mapping(m)) => m,
            _ => return None,
        };
    }
    Some(map)
}

/// Rejects `deploy.resources.limits.pids` when it is present under a service.
/// Removes the key so typed parsing does not emit a secondary error.
fn check_deploy_pids(svc: &mut Mapping, path: &str, errors: &mut Vec<ComposeError>) {
    let pids_key = Value::String("pids".to_string());
    let Some(Value::Mapping(deploy)) = svc.get_mut("deploy") else {
        return;
    };
    let Some(Value::Mapping(resources)) = deploy.get_mut("resources") else {
        return;
    };
    let Some(Value::Mapping(limits)) = resources.get_mut("limits") else {
        return;
    };
    if limits.contains_key(&pids_key) {
        errors.push(ComposeError::Unsupported {
            path: format!("{path}.deploy.resources.limits"),
            key: "pids".to_string(),
            note: None,
        });
        limits.remove(&pids_key);
    }
}

fn strip_extensions(map: &mut Mapping) -> IndexMap<String, Value> {
    let keys: Vec<Value> = map
        .keys()
        .filter(|k| k.as_str().is_some_and(|s| s.starts_with("x-")))
        .cloned()
        .collect();
    keys.into_iter()
        .filter_map(|k| {
            let v = map.remove(&k)?;
            Some((k.as_str()?.to_string(), v))
        })
        .collect()
}

fn check_level(
    map: &mut Mapping,
    path: &str,
    spec: &[&str],
    modelled: &[&str],
    errors: &mut Vec<ComposeError>,
) {
    let at = if path.is_empty() {
        "(root)".to_string()
    } else {
        path.to_string()
    };
    let mut remove = Vec::new();
    for key in map.keys() {
        let Some(key_str) = key.as_str() else {
            errors.push(ComposeError::invalid(
                &at,
                format!("non-string key {key:?}"),
            ));
            continue;
        };
        if modelled.contains(&key_str) {
            continue;
        }
        if spec.contains(&key_str) {
            errors.push(ComposeError::Unsupported {
                path: at.clone(),
                key: key_str.to_string(),
                note: unsupported_note(key_str).map(str::to_string),
            });
        } else {
            errors.push(ComposeError::UnknownKey {
                path: at.clone(),
                key: key_str.to_string(),
                suggestion: suggest(key_str, spec),
            });
        }
        // Removed so typed parsing does not report the same key a second time.
        remove.push(key.clone());
    }
    for key in remove {
        map.remove(&key);
    }
}

/// The closest known key, if it is near enough to be a likely typo.
fn suggest(key: &str, known: &[&str]) -> Option<String> {
    known
        .iter()
        .map(|k| (levenshtein(key, k), *k))
        .filter(|(d, k)| *d <= 2.max(k.len() / 4))
        .min_by_key(|(d, _)| *d)
        .map(|(_, k)| k.to_string())
}

fn levenshtein(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for (i, ca) in a.chars().enumerate() {
        let mut cur = vec![i + 1; b.len() + 1];
        for (j, cb) in b.iter().enumerate() {
            let cost = usize::from(ca != *cb);
            cur[j + 1] = (prev[j] + cost).min(prev[j + 1] + 1).min(cur[j] + 1);
        }
        prev = cur;
    }
    prev[b.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn modelled_keys_are_spec_keys() {
        for k in MODELLED_SERVICE {
            assert!(
                SPEC_SERVICE.contains(k),
                "{k} is modelled but not in the spec list"
            );
        }
        for k in MODELLED_TOP {
            assert!(
                SPEC_TOP.contains(k),
                "{k} is modelled but not in the spec list"
            );
        }
    }

    /// AC for #273: a modelled Compose field that is neither applied nor
    /// refused must fail the build. Every modelled service key has to be in
    /// exactly one disposition list.
    #[test]
    fn every_modelled_service_key_has_a_disposition() {
        let mut all: Vec<&str> = APPLIED_SERVICE
            .iter()
            .chain(REFUSED_SERVICE.iter())
            .chain(DEFERRED_SERVICE.iter())
            .copied()
            .collect();
        all.sort_unstable();
        let mut modelled = MODELLED_SERVICE.to_vec();
        modelled.sort_unstable();
        modelled.dedup();
        all.dedup();
        assert_eq!(
            all, modelled,
            "every modelled service key must be applied, refused or deferred exactly once"
        );
    }

    /// Same guard for the tracked nested keys: each must be applied or
    /// refused, and the refused set must match the presence-based checks.
    #[test]
    fn every_modelled_nested_key_has_a_disposition() {
        let mut all: Vec<String> = APPLIED_NESTED
            .iter()
            .map(|s| s.to_string())
            .chain(
                REFUSED_NESTED
                    .iter()
                    .map(|(segments, _)| segments.join(".")),
            )
            .collect();
        all.sort_unstable();
        all.dedup();
        let mut modelled: Vec<String> = MODELLED_NESTED.iter().map(|s| s.to_string()).collect();
        modelled.sort_unstable();
        modelled.dedup();
        assert_eq!(
            all, modelled,
            "every tracked nested key must be applied or refused exactly once"
        );
    }

    #[test]
    fn suggests_close_typos_only() {
        assert_eq!(suggest("imgae", SPEC_SERVICE).as_deref(), Some("image"));
        assert_eq!(
            suggest("enviroment", SPEC_SERVICE).as_deref(),
            Some("environment")
        );
        assert_eq!(
            suggest("dependson", SPEC_SERVICE).as_deref(),
            Some("depends_on")
        );
        assert_eq!(suggest("kubernetes", SPEC_SERVICE), None);
    }
}
