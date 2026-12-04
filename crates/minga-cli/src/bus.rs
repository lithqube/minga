//! Shared NATS connection helper for the CLI.
//!
//! Every Minga process that talks to NATS goes through [`connect_bus`], so
//! there is exactly one place where TLS is decided. A caller cannot
//! accidentally use a different trust policy from its siblings.
//!
//! Rules enforced here:
//!
//! - TLS material is all-or-nothing. A half-configured setup is an error,
//!   never a silent downgrade to plaintext.
//! - In secure mode the URL must be `tls://` and must name the expected
//!   server certificate.
//! - The URL scheme and the TLS configuration must agree: a `tls://` URL
//!   without material is rejected rather than connected in the clear.

use std::sync::Arc;

use minga_bus::tls::NatsTlsConfig;
use minga_bus::{BusError, EventBus};
use minga_state::types::{Tenant, DEFAULT_TENANT_ID};

/// Errors from building a bus connection.
#[derive(Debug, thiserror::Error)]
pub enum ConnectError {
    #[error("incomplete TLS configuration: {0}")]
    TlsConfig(String),

    #[error("cannot connect to NATS at {url}: {reason}")]
    Connect { url: String, reason: String },
    #[error("NATS credentials file is invalid: {0}")]
    CredentialsFile(String),
}

/// Connect to NATS, using TLS when the environment provides material.
///
/// `url` is the server URL as given by the user. The environment variables
/// `MINGA_NATS_TLS_CA`, `MINGA_NATS_TLS_CERT`, `MINGA_NATS_TLS_KEY` and
/// `MINGA_NATS_TLS_SERVER_NAME` select secure mode.
/// `MINGA_NATS_CREDENTIALS_FILE` selects a NATS user credentials file. Its
/// contents are used only over TLS, and the file must be owner-only.
///
/// In secure mode `url` may be a comma-separated seed list for a NATS
/// cluster. `replicas` raises the replicated streams and buckets (see
/// `NatsBus::ensure_replicas`); pass 1 to leave them as they are.
///
/// The returned bus is boxed as `Arc<dyn EventBus>` so all callers share one
/// type regardless of transport.
pub async fn connect_bus(
    url: &str,
    token: Option<&str>,
    replicas: usize,
    system_credentials_file: Option<&std::path::Path>,
) -> Result<Arc<dyn EventBus>, ConnectError> {
    connect_nats_bus(url, token, replicas, system_credentials_file)
        .await
        .map(|bus| bus as Arc<dyn EventBus>)
}

/// Connects a manager sidecar now and keeps retrying the requested replica
/// count while its NATS route cluster forms.
pub async fn connect_bus_with_replica_retry(
    url: &str,
    token: Option<&str>,
    replicas: usize,
    system_credentials_file: Option<&std::path::Path>,
) -> Result<Arc<dyn EventBus>, ConnectError> {
    let bus = connect_nats_bus(url, token, 1, system_credentials_file).await?;
    let replica_bus = bus.clone();
    tokio::spawn(async move {
        loop {
            if let Err(error) = replica_bus.ensure_replicas(replicas).await {
                tracing::debug!(%error, replicas, "NATS cluster replicas not ready yet");
            }
            tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        }
    });
    Ok(bus)
}

async fn connect_nats_bus(
    url: &str,
    token: Option<&str>,
    replicas: usize,
    system_credentials_file: Option<&std::path::Path>,
) -> Result<Arc<minga_bus::NatsBus>, ConnectError> {
    let tls = NatsTlsConfig::from_env().map_err(|e| ConnectError::TlsConfig(e.to_string()))?;
    // Explicit flag wins; environment variables provide process-wide defaults.
    let token = token
        .map(str::to_owned)
        .or_else(|| std::env::var("MINGA_NATS_TOKEN").ok());
    let credentials = credentials_from_env()?;
    if token.is_some() && credentials.is_some() {
        return Err(ConnectError::TlsConfig(
            "NATS token and JWT credentials cannot be used together".to_string(),
        ));
    }

    let connect_error = |e: minga_bus::BusError| ConnectError::Connect {
        url: url.to_string(),
        reason: e.to_string(),
    };
    let system_tls = tls.clone();
    let bus = match tls {
        Some(config) => match credentials.as_deref() {
            Some(credentials) => {
                minga_bus::NatsBus::connect_secure_with_credentials(url, &config, credentials)
                    .await
                    .map_err(connect_error)?
            }
            None => minga_bus::NatsBus::connect_secure(url, &config)
                .await
                .map_err(connect_error)?,
        },
        None => {
            if credentials.is_some() {
                return Err(ConnectError::TlsConfig(
                    "NATS JWT credentials require TLS transport".to_string(),
                ));
            }
            // Plaintext is a loopback-only development mode. A token adds
            // credential-checking but does not make plaintext routable.
            let authority = url.strip_prefix("nats://").and_then(|rest| {
                if rest.contains(['/', '?', '@', ',']) {
                    return None;
                }
                rest.rsplit_once(':')
            });
            let loopback = authority.is_some_and(|(host, port)| {
                matches!(host, "127.0.0.1" | "localhost" | "[::1]")
                    && port.parse::<u16>().is_ok_and(|port| port != 0)
            });
            if !loopback {
                return Err(ConnectError::TlsConfig(
                    "plaintext NATS is restricted to loopback; configure TLS for remote access"
                        .to_string(),
                ));
            }
            match &token {
                Some(token) => minga_bus::NatsBus::connect_with_token(url, token).await,
                None => minga_bus::NatsBus::connect(url).await,
            }
            .map_err(connect_error)?
        }
    };
    let system_credentials_path = system_credentials_file
        .map(std::path::PathBuf::from)
        .or_else(|| std::env::var_os("MINGA_NATS_SYS_CREDENTIALS_FILE").map(Into::into));
    let system_credentials = system_credentials_path
        .as_deref()
        .map(read_credentials_file)
        .transpose()?;
    if (std::env::var_os("MINGA_NATS_OPERATOR_JWT").is_some() || system_credentials_file.is_some())
        && system_credentials.is_none()
    {
        return Err(ConnectError::TlsConfig(
            "operator/JWT mode requires MINGA_NATS_SYS_CREDENTIALS_FILE for resolver updates"
                .to_string(),
        ));
    }
    if let Some(credentials) = system_credentials.as_deref() {
        let config = system_tls.as_ref().ok_or_else(|| {
            ConnectError::TlsConfig("SYS-account credentials require NATS TLS".to_string())
        })?;
        bus.enable_system_account(url, config, credentials)
            .await
            .map_err(connect_error)?;
    }
    bus.ensure_replicas(replicas).await.map_err(connect_error)?;
    Ok(bus)
}

fn credentials_from_env() -> Result<Option<String>, ConnectError> {
    let Some(path) = std::env::var_os("MINGA_NATS_CREDENTIALS_FILE") else {
        return Ok(None);
    };
    let path = std::path::PathBuf::from(path);
    read_credentials_file(&path).map(Some)
}

fn read_credentials_file(path: &std::path::Path) -> Result<String, ConnectError> {
    let bytes =
        crate::read_owner_only_file(path, 64 * 1024).map_err(ConnectError::CredentialsFile)?;
    String::from_utf8(bytes)
        .map_err(|_| ConnectError::CredentialsFile(format!("{} is not UTF-8", path.display())))
}

/// Connect a worker with read-only assignment access and owner-scoped writes.
///
/// Unlike [`connect_bus`], this never creates buckets or raises replicas.
pub async fn connect_worker_bus(
    url: &str,
    token: Option<&str>,
    node_id: u64,
    tenant_id: &str,
) -> Result<Arc<dyn EventBus>, ConnectError> {
    let tls =
        NatsTlsConfig::from_env().map_err(|error| ConnectError::TlsConfig(error.to_string()))?;
    let credentials = credentials_from_env()?;
    let token = token
        .map(String::from)
        .or_else(|| std::env::var("MINGA_NATS_TOKEN").ok());
    let connect_error = |error: minga_bus::BusError| ConnectError::Connect {
        url: url.to_string(),
        reason: error.to_string(),
    };
    if token.is_some() && credentials.is_some() {
        return Err(ConnectError::TlsConfig(
            "NATS token and JWT credentials cannot be used together".to_string(),
        ));
    }
    let bus = match tls {
        Some(config) => match credentials.as_deref() {
            Some(credentials) => minga_bus::NatsBus::connect_worker_secure_with_credentials(
                url,
                &config,
                credentials,
                node_id,
                tenant_id,
            )
            .await
            .map_err(connect_error)?,
            None => minga_bus::NatsBus::connect_worker_secure(url, &config, node_id, tenant_id)
                .await
                .map_err(connect_error)?,
        },
        None => {
            if credentials.is_some() {
                return Err(ConnectError::TlsConfig(
                    "NATS JWT credentials require TLS transport".to_string(),
                ));
            }
            let authority = url.strip_prefix("nats://").and_then(|rest| {
                if rest.contains(['/', '?', '@', ',']) {
                    return None;
                }
                rest.rsplit_once(':')
            });
            let loopback = authority.is_some_and(|(host, port)| {
                matches!(host, "127.0.0.1" | "localhost" | "[::1]")
                    && port.parse::<u16>().is_ok_and(|port| port != 0)
            });
            if !loopback {
                return Err(ConnectError::TlsConfig(
                    "plaintext NATS is restricted to loopback; configure TLS for remote access"
                        .to_string(),
                ));
            }
            match token {
                Some(token) => {
                    minga_bus::NatsBus::connect_worker_with_token(url, &token, node_id, tenant_id)
                        .await
                }
                None => minga_bus::NatsBus::connect_worker(url, node_id, tenant_id).await,
            }
            .map_err(connect_error)?
        }
    };
    Ok(bus)
}

/// Provisions every tenant's bus resources when a manager starts. A tenant other
/// than `default` that a delete holds is left unprovisioned and does not stop the
/// manager: only an API on a running manager can finish or release that delete.
pub async fn configure_tenants(bus: &dyn EventBus, tenants: &[Tenant]) -> Result<(), String> {
    for tenant in tenants {
        // Claim first: on a bus that lost its markers, provisioning alone would
        // write generation 0 and this tenant's delete would be refused.
        let mut provisioned = match bus.claim_tenant(&tenant.id, tenant.generation).await {
            // Held: provisioning judges the marker.
            Ok(()) | Err(BusError::Fenced(_)) => {
                bus.configure_tenant_quota(&tenant.id, &tenant.quotas).await
            }
            Err(error) => Err(error),
        };
        if tenant.id == DEFAULT_TENANT_ID && matches!(provisioned, Err(BusError::Fenced(_))) {
            provisioned = release_default_tenant(bus, tenant).await;
        }
        match provisioned {
            Ok(()) => {}
            // Never `default`: held, its callers' writes fail and no DELETE can
            // release it, so the manager stops and the next start tries again.
            Err(error @ BusError::Fenced(_)) if tenant.id != DEFAULT_TENANT_ID => tracing::warn!(
                tenant = %tenant.id,
                %error,
                "tenant not provisioned; send DELETE /minga/tenants/<id> again: \
                 a tenant that still owns resources is refused and released, an empty one is removed"
            ),
            Err(error) => {
                return Err(format!(
                    "cannot configure bus resources for tenant {}: {error}",
                    tenant.id
                ))
            }
        }
    }
    Ok(())
}

/// Releases a delete that holds `default`, then provisions it. `default` is never
/// removed, so such a delete can only be refused, and the API cannot take the
/// repeat that would release it: it refuses writes it cannot audit.
async fn release_default_tenant(bus: &dyn EventBus, tenant: &Tenant) -> minga_bus::Result<()> {
    if let Some(fence) = bus
        .begin_tenant_delete(&tenant.id, Some(tenant.generation))
        .await?
    {
        bus.abort_tenant_delete(&tenant.id, fence).await?;
    }
    bus.configure_tenant_quota(&tenant.id, &tenant.quotas).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tenant(id: &str) -> Tenant {
        Tenant {
            id: id.into(),
            name: id.into(),
            quotas: Default::default(),
            created_at: 1,
            generation: 1,
            nats_revoked_user_public_keys: Vec::new(),
        }
    }

    #[tokio::test]
    async fn a_tenant_a_delete_holds_does_not_stop_manager_startup() {
        let bus = minga_bus::MemoryBus::new();
        bus.begin_tenant_delete("held", Some(1))
            .await
            .unwrap()
            .unwrap();

        configure_tenants(bus.as_ref(), &[tenant("held"), tenant("later")])
            .await
            .unwrap();
        // The one after it was provisioned; the held one was left alone.
        assert!(bus.tenant_resources_exist("later").await.unwrap());
        assert!(!bus.tenant_resources_exist("held").await.unwrap());
    }

    #[tokio::test]
    async fn manager_startup_releases_a_held_default_tenant() {
        let bus = minga_bus::MemoryBus::new();
        bus.begin_tenant_delete("default", Some(1))
            .await
            .unwrap()
            .unwrap();

        configure_tenants(bus.as_ref(), &[tenant("default")])
            .await
            .unwrap();
        bus.claim_tenant("default", 1).await.unwrap();
        assert!(bus.tenant_resources_exist("default").await.unwrap());
    }

    #[tokio::test]
    async fn manager_startup_stops_when_default_cannot_be_released() {
        let bus = minga_bus::MemoryBus::new();
        bus.begin_tenant_delete("default", Some(1))
            .await
            .unwrap()
            .unwrap();
        bus.fail_next_tenant_abort();

        let error = configure_tenants(bus.as_ref(), &[tenant("default")])
            .await
            .unwrap_err();
        assert!(error.contains("default"), "{error}");
    }

    #[tokio::test]
    async fn manager_startup_records_each_tenants_generation_on_a_bus_without_markers() {
        let bus = minga_bus::MemoryBus::new();
        // A bus that lost its data: the records outlived the markers.
        configure_tenants(bus.as_ref(), &[tenant("kept")])
            .await
            .unwrap();

        // The marker names the record's generation, so the tenant's own delete
        // is the only one it admits.
        assert!(bus.claim_tenant("kept", 2).await.is_err());
        assert!(bus.begin_tenant_delete("kept", Some(1)).await.is_ok());
    }

    /// On NATS, unlike the memory bus, provisioning writes a missing marker as
    /// generation 0, so the claim has to come first. Needs `nats-server`.
    #[tokio::test]
    async fn manager_startup_claims_a_tenant_before_nats_provisioning_marks_it() {
        let dir = tempfile::tempdir().unwrap();
        let free_port = || {
            std::net::TcpListener::bind("127.0.0.1:0")
                .unwrap()
                .local_addr()
                .unwrap()
                .port()
        };
        let sidecar = crate::sidecar::NatsSidecar::start(&crate::sidecar::SidecarOptions {
            data_dir: dir.path().to_owned(),
            client_port: free_port(),
            monitor_port: free_port(),
            ..Default::default()
        })
        .await
        .expect("start nats-server");
        let bus = minga_bus::NatsBus::connect(sidecar.client_url())
            .await
            .unwrap();

        configure_tenants(bus.as_ref(), &[tenant("kept")])
            .await
            .unwrap();

        // The marker names the record's generation, not 0.
        bus.claim_tenant("kept", 1).await.unwrap();
    }

    #[tokio::test]
    async fn any_other_provisioning_failure_still_stops_manager_startup() {
        let bus = minga_bus::MemoryBus::new();
        // An ID the bus refuses to provision, which is not a fence.
        let error = configure_tenants(bus.as_ref(), &[tenant("bad.id")])
            .await
            .unwrap_err();
        assert!(error.contains("bad.id"), "{error}");
    }

    #[test]
    fn tls_url_without_material_is_rejected() {
        // SAFETY: single-threaded test process; env is process-global.
        for var in [
            "MINGA_NATS_TLS_CA",
            "MINGA_NATS_TLS_CERT",
            "MINGA_NATS_TLS_KEY",
            "MINGA_NATS_TLS_SERVER_NAME",
        ] {
            std::env::remove_var(var);
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        match rt.block_on(connect_bus("tls://localhost:4222", None, 1, None)) {
            Ok(_) => panic!("tls:// without material must be refused"),
            Err(ConnectError::TlsConfig(_)) => {}
            Err(other) => panic!("unexpected error variant: {other}"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn credentials_file_requires_owner_only_permissions() {
        use std::os::unix::fs::PermissionsExt;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("worker.creds");
        std::fs::write(&path, "private credentials").unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(read_credentials_file(&path).unwrap(), "private credentials");

        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let error = read_credentials_file(&path).unwrap_err();
        assert!(matches!(error, ConnectError::CredentialsFile(_)));
        assert!(!error.to_string().contains("private credentials"));
    }
}
