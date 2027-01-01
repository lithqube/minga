//! Axum route handlers for the Docker Engine API subset.
//!
//! Each handler is an async function that extracts path/query/body
//! parameters, calls into the [`StateStore`](minga_state::StateStore),
//! and returns a Docker-compatible JSON response.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    Json,
};
use minga_bus::{
    subjects, AuditRecord, EventBus, TaskActualState, TaskStatusReport, UsageEvent, UsageTotals,
};
use minga_state::types::{
    unix_now, ChangeKind, ChangeRequest, ChangeRequestAudit, ChangeRequestStatus, ClusterNode,
    NodeStatus as MingaNodeStatus, ResourceSpec, Service as StateService, Task, Tenant,
    TenantQuotas, DEFAULT_TENANT_ID,
};
use minga_state::{join_token::JoinTokenKey, ApplyRulesStatus, StateStore};
use serde::{Deserialize, Serialize};

use crate::{
    auth::Caller,
    error::{bad_request, conflict, internal, not_found, ok_message, ApiError, ApiResult},
    models::{self, Filters},
    translate,
};

/// Shared state for all handlers.
pub struct AppState {
    pub store: Arc<StateStore>,
    pub bus: Option<Arc<dyn EventBus>>,
    pub join_token_key: Option<Arc<JoinTokenKey>>,
    pub nats_credential_issuer: Option<Arc<crate::nats_credentials::NatsCredentialIssuer>>,
    /// Serializes tenant create and delete inside this manager, see `create_tenant`.
    tenant_lifecycle: tokio::sync::Mutex<()>,
    /// Set when a state import stored NATS revocations it could not publish, so
    /// the leader probe publishes them again within a tick instead of waiting
    /// for the next election.
    nats_revocations_stale: std::sync::atomic::AtomicBool,
}

impl AppState {
    pub fn new(store: Arc<StateStore>) -> Self {
        Self {
            store,
            bus: None,
            join_token_key: None,
            nats_credential_issuer: None,
            tenant_lifecycle: tokio::sync::Mutex::new(()),
            nats_revocations_stale: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn with_bus(store: Arc<StateStore>, bus: Arc<dyn EventBus>) -> Self {
        Self {
            store,
            bus: Some(bus),
            join_token_key: None,
            nats_credential_issuer: None,
            tenant_lifecycle: tokio::sync::Mutex::new(()),
            nats_revocations_stale: std::sync::atomic::AtomicBool::new(false),
        }
    }

    pub fn with_join_token_key(mut self, key: Arc<JoinTokenKey>) -> Self {
        self.join_token_key = Some(key);
        self
    }
    pub fn with_nats_credential_issuer(
        mut self,
        issuer: Arc<crate::nats_credentials::NatsCredentialIssuer>,
    ) -> Self {
        self.nats_credential_issuer = Some(issuer);
        self
    }

    async fn task_statuses(&self) -> ApiResult<HashMap<String, HashMap<String, TaskStatusReport>>> {
        let Some(bus) = &self.bus else {
            return Ok(HashMap::new());
        };
        let tenant_ids = self
            .store
            .list_tenants()
            .await?
            .into_iter()
            .map(|tenant| tenant.id)
            .collect::<Vec<_>>();
        let mut statuses = HashMap::new();
        for (tenant_id, key, bytes) in bus
            .list_all_tenant_status(&tenant_ids)
            .await
            .map_err(|error| internal(error.to_string()))?
        {
            if !key.starts_with("node.") || !key.contains(".task.") {
                continue;
            }
            match TaskStatusReport::from_bytes(&bytes) {
                Ok(report)
                    if key == subjects::kv_node_task_status(report.node_id, &report.task_id) =>
                {
                    statuses
                        .entry(tenant_id)
                        .or_insert_with(HashMap::new)
                        .insert(report.task_id.clone(), report);
                }
                Ok(_) => {}
                Err(error) => {
                    tracing::warn!(key, error = %error, "cannot decode task status");
                }
            }
        }
        Ok(statuses)
    }
}

fn tenant_scope(caller: &Caller) -> ApiResult<&str> {
    caller
        .tenant_id()
        .ok_or_else(|| ApiError::NotFound("resource not found".to_owned()))
}
#[derive(Debug, Deserialize)]
pub struct AddManagerRequest {
    id: u64,
    raft_addr: String,
}

#[derive(Debug, Deserialize)]
pub struct ManagerMigrationRequest {
    manager_ids: Vec<u64>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTenantRequest {
    id: String,
    name: String,
    #[serde(default)]
    quotas: TenantQuotas,
}

#[derive(Debug, Deserialize)]
pub struct UpdateTenantRequest {
    name: String,
    #[serde(default)]
    quotas: TenantQuotas,
}

/// Lists the current Raft voters.
pub async fn list_managers(State(app): State<Arc<AppState>>) -> ApiResult<Json<Vec<u64>>> {
    Ok(Json(app.store.manager_voters().await))
}

/// Adds a manager as a learner, catches it up, and promotes it to a voter.
pub async fn add_manager(
    State(app): State<Arc<AppState>>,
    Json(request): Json<AddManagerRequest>,
) -> ApiResult<(StatusCode, Json<serde_json::Value>)> {
    app.store.add_manager(request.id, request.raft_addr).await?;
    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({"id": request.id})),
    ))
}

/// Removes a manager from the Raft voter set.
pub async fn remove_manager(
    State(app): State<Arc<AppState>>,
    Path(id): Path<u64>,
) -> ApiResult<StatusCode> {
    app.store.remove_manager(id).await?;
    Ok(StatusCode::NO_CONTENT)
}

/// Replaces the v1.2.0 voter set with the explicitly selected managers.
pub async fn migrate_manager_voters(
    State(app): State<Arc<AppState>>,
    Json(request): Json<ManagerMigrationRequest>,
) -> ApiResult<Json<serde_json::Value>> {
    let removed = app
        .store
        .migrate_manager_voters(request.manager_ids)
        .await?;
    Ok(Json(serde_json::json!({"removed_voters": removed})))
}

#[derive(Debug, Deserialize)]
pub struct RaiseApplyRulesRequest {
    level: u32,
}

/// Reads the Raft apply-rule level in force and what each manager implements
/// (ADR 0009). The route is cluster-operator-only: the level is not tenant state.
pub async fn get_apply_rules(
    State(app): State<Arc<AppState>>,
) -> ApiResult<Json<ApplyRulesStatus>> {
    Ok(Json(app.store.apply_rules_status().await?))
}

/// Raises the apply-rule level once every manager implements it. The raise is
/// one-way, so the caller is logged on every attempt, refused or not.
pub async fn raise_apply_rules(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(request): Json<RaiseApplyRulesRequest>,
) -> ApiResult<Json<ApplyRulesStatus>> {
    tracing::warn!(
        caller = %caller.name,
        level = request.level,
        "apply-rule level raise requested"
    );
    match app.store.set_apply_rules(request.level).await {
        Ok(()) => tracing::warn!(
            caller = %caller.name,
            level = request.level,
            "apply-rule level raised"
        ),
        Err(error) => {
            tracing::warn!(
                caller = %caller.name,
                level = request.level,
                %error,
                "apply-rule level raise refused"
            );
            return Err(error.into());
        }
    }
    Ok(Json(app.store.apply_rules_status().await?))
}

/// Lists tenants. This route is available only to cluster operators.
pub async fn list_tenants(State(app): State<Arc<AppState>>) -> ApiResult<Json<Vec<Tenant>>> {
    Ok(Json(app.store.list_tenants().await?))
}

/// Gets one tenant by its stable ID.
pub async fn get_tenant(
    State(app): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> ApiResult<Json<Tenant>> {
    let tenant = app
        .store
        .get_tenant(&id)
        .await?
        .ok_or_else(|| not_found("tenant", &id))?;
    Ok(Json(tenant))
}

/// Creates a tenant with operator-supplied desired quotas.
pub async fn create_tenant(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(request): Json<CreateTenantRequest>,
) -> ApiResult<(StatusCode, Json<Tenant>)> {
    let tenant = Tenant {
        nats_revoked_user_public_keys: Vec::new(),
        id: request.id,
        name: request.name,
        quotas: request.quotas,
        created_at: unix_now(),
        // Nonzero: zero is a tenant from before generations.
        generation: rand::random::<u64>() | 1,
    };
    Tenant::validate_id(&tenant.id).map_err(bad_request)?;
    // One tenant create or delete at a time in this manager: two creates of an
    // ID could otherwise both pass the checks below. Other managers are fenced
    // on the bus: the claim below admits one incarnation, and every delete or
    // provisioning step names the incarnation it acts for (issue #203).
    let _lifecycle = app.tenant_lifecycle.lock().await;
    if app.store.get_tenant(&tenant.id).await?.is_some() {
        return Err(conflict(format!("tenant {} already exists", tenant.id)));
    }
    provision_tenant(&app, &caller.name, &tenant).await?;
    Ok((StatusCode::CREATED, Json(tenant)))
}

/// Claims and configures the bus resources of a tenant that is not in the
/// store, then writes it. The caller holds `tenant_lifecycle`.
async fn provision_tenant(app: &AppState, actor: &str, tenant: &Tenant) -> ApiResult<()> {
    // A tenant that was deleted leaves nothing behind, so anything found here
    // belongs to a previous owner (or to a delete that failed halfway), and a
    // new tenant must not inherit its audit trail, logs, usage or status.
    let bus = app.bus.as_ref().ok_or_else(|| {
        ApiError::Unavailable("tenant bus resource manager is not configured".into())
    })?;
    if bus
        .tenant_resources_exist(&tenant.id)
        .await
        .map_err(|error| ApiError::Unavailable(format!("cannot check bus resources: {error}")))?
    {
        return Err(conflict(format!(
            "tenant {} left bus resources behind; delete the tenant again to remove them, then retry",
            tenant.id
        )));
    }
    let provisioned: ApiResult<()> = async {
        // Refused before JetStream refuses: a tenant whose reservations would
        // exceed the file store is rejected here, with the store size and the
        // total reserved named (issue #261).
        bus.check_tenant_capacity(&tenant.id)
            .await
            .map_err(|error| lifecycle_error("cannot check the JetStream store capacity", error))?;
        bus.claim_tenant(&tenant.id, tenant.generation)
            .await
            .map_err(|error| lifecycle_error("cannot claim the tenant on the bus", error))?;
        configure_tenant_bus(app, tenant).await?;
        append_tenant_audit(
            app,
            &tenant.id,
            actor,
            "tenant.create.requested",
            &format!("/tenants/{}", tenant.id),
        )
        .await
    }
    .await;
    // (error, whether the tenant is certainly not in the store)
    let created = match provisioned {
        Ok(()) => app
            .store
            .create_tenant(tenant.clone())
            .await
            .map_err(|error| (definitely_not_created(&error), ApiError::from(error))),
        Err(error) => Err((true, error)),
    };
    if let Err((undo, error)) = created {
        if undo {
            // Undo whatever the steps above made on the bus, or the retry
            // would be refused as a leftover.
            // Fenced to this incarnation: a claim that was never ours, or a
            // tenant another manager has made since, is left alone.
            let cleanup = match bus
                .begin_tenant_delete(&tenant.id, Some(tenant.generation))
                .await
            {
                Ok(Some(fence)) => bus.delete_tenant_incarnation(&tenant.id, fence).await,
                Ok(None) => Ok(()),
                Err(error) => Err(error),
            };
            if let Err(cleanup) = cleanup {
                tracing::warn!(tenant = %tenant.id, error = %cleanup, "cannot remove bus resources of a tenant that was not created");
            }
        } else {
            // A timed-out write may still have committed. Deleting the bus
            // resources of a tenant that now exists would be worse than a
            // leftover: a retry finds the tenant, or is told to delete it.
            tracing::warn!(tenant = %tenant.id, "tenant create outcome unknown; keeping its bus resources");
        }
        return Err(error);
    }
    Ok(())
}

/// Whether a failed tenant write certainly did not commit and left no tenant
/// that owns the bus resources: the store refused the request itself. Any other
/// error, a timeout or a lost leader say, leaves the outcome open. A conflict
/// is not here: it means the tenant exists, created by another request, and
/// the resources are then its own.
fn definitely_not_created(error: &minga_state::StateError) -> bool {
    use minga_state::StateError as E;
    matches!(
        error,
        E::InvalidTenant(_) | E::NotFound(_) | E::QuotaExceeded(_) | E::BadSnapshot(_)
    )
}

async fn append_tenant_audit(
    app: &AppState,
    tenant_id: &str,
    actor: &str,
    action: &str,
    resource_path: &str,
) -> ApiResult<()> {
    let bus = app
        .bus
        .as_ref()
        .ok_or_else(|| ApiError::Unavailable("tenant audit service is not configured".into()))?;
    bus.append_audit(AuditRecord {
        tenant_id: tenant_id.into(),
        actor: actor.into(),
        action: action.into(),
        resource_path: resource_path.into(),
        occurred_at_unix: unix_now(),
    })
    .await
    .map_err(|error| match error {
        minga_bus::BusError::Fenced(message) => conflict(message),
        error => ApiError::Unavailable(format!("tenant audit append failed: {error}")),
    })
}

/// Maps a refused lifecycle step to 409, any other bus failure to 503.
fn lifecycle_error(what: &str, error: minga_bus::BusError) -> ApiError {
    match error {
        minga_bus::BusError::Fenced(message) => conflict(message),
        // The store is full for this tenant: a refusal, not a bus failure (#261).
        minga_bus::BusError::Capacity(message) => conflict(message),
        error => ApiError::Unavailable(format!("{what}: {error}")),
    }
}

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum ChangeProposal {
    Deploy { service_id: String, image: String },
    Scale { service_id: String, replicas: u32 },
    Rollback { service_id: String },
    Stop { service_id: String },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ChangeRequestQuery {
    id: Option<String>,
    limit: Option<usize>,
    /// Only requests in this state, filtered before `limit`, so a pending
    /// request stays findable behind newer decided ones.
    status: Option<ChangeRequestStatus>,
}

#[derive(Debug, Serialize)]
/// What a reviewer sees of one side of a change: the fields whose values are
/// safe to show. `env`, secret references and egress stay out (they can hold
/// sensitive values); a change to them still appears by name in `changed_fields`.
struct ChangeServiceSummary {
    image: String,
    replicas: u32,
    mode: minga_state::types::ServiceMode,
    ports: Vec<minga_state::types::PortMapping>,
    networks: Vec<String>,
    constraints: Vec<String>,
}

impl From<&StateService> for ChangeServiceSummary {
    fn from(service: &StateService) -> Self {
        Self {
            image: service.image.clone(),
            replicas: service.replicas,
            mode: service.mode,
            ports: service.ports.clone(),
            networks: service.networks.clone(),
            constraints: service.constraints.clone(),
        }
    }
}

#[derive(Debug, Serialize)]
pub struct ChangeRequestView {
    id: String,
    tenant_id: String,
    service_id: String,
    requester: String,
    created_at_unix: u64,
    expires_at_unix: u64,
    kind: ChangeKind,
    before: ChangeServiceSummary,
    after: ChangeServiceSummary,
    /// Every spec field approval would change, by name only: a rollback can
    /// change ports or networks while image and replicas stay the same.
    /// Values are omitted because `env` can hold secrets.
    changed_fields: Vec<String>,
    /// The exact diff, one entry per changed field, with environment values
    /// replaced by `<hidden>`.
    changes: Vec<FieldChange>,
    /// Environment keys whose hidden values differ, as `env.KEY` paths.
    hidden_changes: Vec<String>,
    status: ChangeRequestStatus,
    reviewer: Option<String>,
    decided_at_unix: Option<u64>,
    audit: Vec<ChangeRequestAudit>,
}

#[derive(Debug, Serialize)]
struct FieldChange {
    field: String,
    before: serde_json::Value,
    after: serde_json::Value,
}

/// Maps whose values can be secrets: shown by key only.
const HIDDEN_MAPS: [&str; 2] = ["env", "sandbox_env"];

/// `value` with every hidden map's values replaced by `<hidden>`, recording
/// in `changed` the paths of hidden values that differ from `other`.
fn redact(
    value: &serde_json::Value,
    other: &serde_json::Value,
    path: &str,
    changed: &mut Vec<String>,
) -> serde_json::Value {
    use serde_json::Value;
    match value {
        Value::Object(fields) => Value::Object(
            fields
                .iter()
                .map(|(key, field)| {
                    let path = if path.is_empty() {
                        key.clone()
                    } else {
                        format!("{path}.{key}")
                    };
                    let other_field = other.get(key).unwrap_or(&Value::Null);
                    let shown = match field.as_object() {
                        Some(map) if HIDDEN_MAPS.contains(&key.as_str()) => Value::Object(
                            map.iter()
                                .map(|(name, secret)| {
                                    if other_field.get(name) != Some(secret) {
                                        changed.push(format!("{path}.{name}"));
                                    }
                                    (name.clone(), Value::String("<hidden>".into()))
                                })
                                .collect(),
                        ),
                        _ => redact(field, other_field, &path, changed),
                    };
                    (key.clone(), shown)
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(
            items
                .iter()
                .enumerate()
                .map(|(index, item)| {
                    let other_item = other.get(index).unwrap_or(&Value::Null);
                    redact(item, other_item, &format!("{path}[{index}]"), changed)
                })
                .collect(),
        ),
        _ => value.clone(),
    }
}

/// The redacted diff of every changed field, and the hidden paths that changed.
fn service_changes(
    before: &StateService,
    after: &StateService,
    fields: &[String],
) -> (Vec<FieldChange>, Vec<String>) {
    let (before, after) = (
        serde_json::to_value(before).unwrap_or_default(),
        serde_json::to_value(after).unwrap_or_default(),
    );
    let null = serde_json::Value::Null;
    let mut hidden = Vec::new();
    let changes = fields
        .iter()
        .map(|field| {
            let (old, new) = (
                before.get(field).unwrap_or(&null),
                after.get(field).unwrap_or(&null),
            );
            // Both directions, so added, removed and changed keys all show.
            let wrap = |value: &serde_json::Value| serde_json::json!({ field.as_str(): value });
            let old_shown = redact(&wrap(old), &wrap(new), "", &mut hidden);
            let new_shown = redact(&wrap(new), &wrap(old), "", &mut hidden);
            FieldChange {
                field: field.clone(),
                before: old_shown[field.as_str()].clone(),
                after: new_shown[field.as_str()].clone(),
            }
        })
        .collect();
    hidden.sort();
    hidden.dedup();
    (changes, hidden)
}

/// Top-level service fields that differ, ignoring the rollback history.
fn changed_service_fields(before: &StateService, after: &StateService) -> Vec<String> {
    let as_object = |service: &StateService| match serde_json::to_value(service) {
        Ok(serde_json::Value::Object(fields)) => fields,
        _ => serde_json::Map::new(),
    };
    let (before, after) = (as_object(before), as_object(after));
    let mut names: Vec<String> = before
        .keys()
        .chain(after.keys())
        .filter(|name| name.as_str() != "previous" && before.get(*name) != after.get(*name))
        .cloned()
        .collect();
    names.sort();
    names.dedup();
    names
}

impl From<ChangeRequest> for ChangeRequestView {
    fn from(request: ChangeRequest) -> Self {
        let changed_fields = changed_service_fields(&request.before, &request.after);
        let (changes, hidden_changes) =
            service_changes(&request.before, &request.after, &changed_fields);
        Self {
            id: request.id,
            tenant_id: request.tenant_id,
            service_id: request.service_id,
            requester: request.requester,
            created_at_unix: request.created_at_unix,
            expires_at_unix: request.expires_at_unix,
            kind: request.kind,
            before: ChangeServiceSummary::from(&request.before),
            after: ChangeServiceSummary::from(&request.after),
            changed_fields,
            changes,
            hidden_changes,
            status: request.status,
            reviewer: request.reviewer,
            decided_at_unix: request.decided_at_unix,
            audit: request.audit,
        }
    }
}

const CHANGE_REQUEST_TTL_SECS: u64 = 15 * 60;

fn new_change_request_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT_ID: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos());
    format!(
        "cr-{:x}-{:x}-{:x}",
        nanos,
        std::process::id(),
        NEXT_ID.fetch_add(1, Ordering::Relaxed)
    )
}

pub async fn create_change_request(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(proposal): Json<ChangeProposal>,
) -> ApiResult<(StatusCode, Json<ChangeRequestView>)> {
    let tenant_id = tenant_scope(&caller)?;
    let (service_id, kind) = match &proposal {
        ChangeProposal::Deploy { service_id, .. } => (service_id.clone(), ChangeKind::Deploy),
        ChangeProposal::Scale { service_id, .. } => (service_id.clone(), ChangeKind::Scale),
        ChangeProposal::Rollback { service_id } => (service_id.clone(), ChangeKind::Rollback),
        ChangeProposal::Stop { service_id } => (service_id.clone(), ChangeKind::Stop),
    };
    if service_id.is_empty() || service_id.len() > 400 {
        return Err(bad_request("service_id must be between 1 and 400 bytes"));
    }
    let before = find_service(&app, tenant_id, &service_id)
        .await?
        .ok_or_else(|| not_found("service", &service_id))?;
    let service_id = before.id.clone();
    // A global service runs one task per eligible node and ignores
    // `replicas`, so a replica change would be approved but never take effect.
    if matches!(kind, ChangeKind::Scale | ChangeKind::Stop)
        && before.mode == minga_state::types::ServiceMode::Global
    {
        return Err(bad_request(
            "scale and stop apply only to replicated services",
        ));
    }
    let mut after = before.clone();
    match proposal {
        ChangeProposal::Deploy { image, .. } => {
            if before.agent.is_some()
                || image.trim().is_empty()
                || image.len() > 512
                || !image.is_ascii()
                || image.chars().any(char::is_control)
            {
                return Err(bad_request(
                    "deploy requires a container image of 1–512 printable ASCII bytes",
                ));
            }
            let mut prior = before.clone();
            prior.previous = None;
            after.previous = Some(Box::new(prior));
            after.image = image;
        }
        ChangeProposal::Scale { replicas, .. } => {
            if !(1..=translate::MAX_SERVICE_REPLICAS).contains(&replicas) {
                return Err(bad_request(format!(
                    "replicas must be between 1 and {}",
                    translate::MAX_SERVICE_REPLICAS
                )));
            }
            after.replicas = replicas;
        }
        ChangeProposal::Rollback { .. } => {
            let Some(mut previous) = before.previous.as_deref().cloned() else {
                return Err(conflict("service has no rollback revision"));
            };
            if previous.check_agent_egress().is_err() {
                return Err(conflict("the rollback revision is no longer a valid spec"));
            }
            let mut current = before.clone();
            current.previous = None;
            previous.previous = Some(Box::new(current));
            after = previous;
        }
        ChangeProposal::Stop { .. } => after.replicas = 0,
    }
    check_tenant_binds(&app, tenant_id, &after)?;
    let created_at_unix = unix_now();
    let request = ChangeRequest {
        id: new_change_request_id(),
        tenant_id: tenant_id.to_owned(),
        service_id: service_id.clone(),
        requester: caller.name.clone(),
        created_at_unix,
        expires_at_unix: created_at_unix.saturating_add(CHANGE_REQUEST_TTL_SECS),
        kind,
        before,
        after,
        status: ChangeRequestStatus::Pending,
        reviewer: None,
        decided_at_unix: None,
        audit: Vec::new(),
    };
    let persisted = app.store.create_change_request(request).await?;
    record_change_audit(
        &app,
        tenant_id,
        &caller.name,
        "change_request.created",
        &persisted.id,
    )
    .await;
    Ok((
        StatusCode::CREATED,
        Json(ChangeRequestView::from(persisted)),
    ))
}

pub async fn list_change_requests(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<ChangeRequestQuery>,
) -> ApiResult<Json<Vec<ChangeRequestView>>> {
    let tenant_id = tenant_scope(&caller)?;
    let limit = query.limit.unwrap_or(100).clamp(1, 100);
    // Reads only this tenant's key range, which holds at most 256 requests.
    let mut requests = app.store.list_change_requests(tenant_id).await?;
    if let Some(id) = query.id {
        requests.retain(|request| request.id == id);
    }
    if let Some(status) = query.status {
        requests.retain(|request| request.status == status);
    }
    requests.sort_unstable_by(|left, right| {
        right
            .created_at_unix
            .cmp(&left.created_at_unix)
            .then_with(|| left.id.cmp(&right.id))
    });
    requests.truncate(limit);
    Ok(Json(
        requests.into_iter().map(ChangeRequestView::from).collect(),
    ))
}

/// Appends a change-request audit line after the Raft write committed. A
/// failure is logged, not returned: the write has happened, and a retry
/// would create a second request or hit a terminal one.
async fn record_change_audit(app: &AppState, tenant_id: &str, actor: &str, action: &str, id: &str) {
    let path = format!("/minga/change-requests/{id}");
    if let Err(error) = append_tenant_audit(app, tenant_id, actor, action, &path).await {
        tracing::warn!(%error, tenant_id, action, id, "change request committed but its audit line was not appended");
    }
}

/// The change request from the local replica. A follower can answer a create
/// (which commits on the leader) before applying it, so a miss waits briefly.
/// shortcut: up to 2s of replication lag; past that the 404 is honest for this
/// node, upgrade to a leader read-index if decisions must route through any node.
async fn committed_change_request(
    app: &AppState,
    tenant_id: &str,
    id: &str,
) -> ApiResult<Option<ChangeRequest>> {
    for _ in 0..40 {
        if let Some(request) = app.store.get_change_request(tenant_id, id).await? {
            return Ok(Some(request));
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    Ok(app.store.get_change_request(tenant_id, id).await?)
}

async fn decide_change_request(
    app: &AppState,
    caller: &Caller,
    id: &str,
    approve: bool,
) -> ApiResult<Json<ChangeRequestView>> {
    let tenant_id = tenant_scope(caller)?;
    let Some(request) = committed_change_request(app, tenant_id, id).await? else {
        return Err(not_found("change request", id));
    };
    // Approval writes the reviewed spec directly, so it passes the same
    // admission as a service update. Raft still re-checks the base spec.
    if approve
        && request.status == ChangeRequestStatus::Pending
        && unix_now() < request.expires_at_unix
    {
        check_tenant_binds(app, tenant_id, &request.after)?;
        check_service_secrets(app, tenant_id, &request.after).await?;
        ensure_placeable(app, &request.after, Some(&request.service_id)).await?;
    }
    let decided = app
        .store
        .decide_change_request(
            id.to_owned(),
            tenant_id.to_owned(),
            caller.name.clone(),
            approve,
            unix_now(),
        )
        .await?;
    // Raft returns only transitions this decision made, so each audit line
    // is attributed to the reviewer who caused it.
    let (action, refused) = match decided.status {
        ChangeRequestStatus::Approved => ("change_request.approved_and_applied", None),
        ChangeRequestStatus::Rejected => ("change_request.rejected", None),
        ChangeRequestStatus::Expired => ("change_request.expired", Some("change request expired")),
        ChangeRequestStatus::Superseded => (
            "change_request.superseded",
            Some("service changed after this request was created"),
        ),
        ChangeRequestStatus::Pending => {
            return Err(internal("change request decision left it pending"));
        }
    };
    record_change_audit(app, tenant_id, &caller.name, action, id).await;
    if let Some(message) = refused {
        return Err(conflict(message));
    }
    Ok(Json(ChangeRequestView::from(decided)))
}

pub async fn approve_change_request(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<ChangeRequestView>> {
    decide_change_request(&app, &caller, &id, true).await
}

pub async fn reject_change_request(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<ChangeRequestView>> {
    decide_change_request(&app, &caller, &id, false).await
}

/// Updates a tenant's display name and quotas.
pub async fn update_tenant(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
    Json(request): Json<UpdateTenantRequest>,
) -> ApiResult<StatusCode> {
    let current = app
        .store
        .get_tenant(&id)
        .await?
        .ok_or_else(|| ApiError::NotFound("tenant not found".into()))?;
    append_tenant_audit(
        &app,
        &current.id,
        &caller.name,
        "tenant.update.requested",
        &format!("/tenants/{}", current.id),
    )
    .await?;
    app.store
        .update_tenant(id.clone(), request.name, request.quotas)
        .await?;
    let tenant = app
        .store
        .get_tenant(id)
        .await?
        .ok_or_else(|| ApiError::NotFound("tenant not found".into()))?;
    configure_tenant_bus(&app, &tenant).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn configure_tenant_bus(app: &AppState, tenant: &Tenant) -> ApiResult<()> {
    let bus = app.bus.as_ref().ok_or_else(|| {
        ApiError::Unavailable("tenant bus resource manager is not configured".into())
    })?;
    bus.configure_tenant_quota(&tenant.id, &tenant.quotas)
        .await
        .map_err(|error| {
            ApiError::Unavailable(format!(
                "cannot configure bus resources for tenant {}: {error}",
                tenant.id
            ))
        })
}

/// Deletes an empty tenant, then everything it has on the bus.
///
/// A delete that failed after the tenant left Raft can be repeated: the tenant
/// is gone, its bus resources are not, and that is enough to finish the job.
pub async fn delete_tenant(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<StatusCode> {
    Tenant::validate_id(&id).map_err(bad_request)?;
    let _lifecycle = app.tenant_lifecycle.lock().await;
    let tenant = app.store.get_tenant(&id).await?;
    if tenant.is_some() {
        match append_tenant_audit(
            &app,
            &id,
            &caller.name,
            "tenant.delete.requested",
            &format!("/tenants/{id}"),
        )
        .await
        {
            // A delete already holds the tenant, so provisioning the audit
            // stream is refused; this is the retry of that delete.
            Ok(()) | Err(ApiError::Conflict(_)) => {}
            Err(error) => return Err(error),
        }
    }
    let bus = app.bus.as_ref().ok_or_else(|| {
        ApiError::Unavailable("tenant bus resource manager is not configured".into())
    })?;
    // Take the tenant's bus resources before the record goes: from here no
    // create or provisioning can start, and a retry on another manager takes
    // the delete over and fences this one.
    let fence = bus
        .begin_tenant_delete(&id, tenant.as_ref().map(|tenant| tenant.generation))
        .await
        .map_err(|error| lifecycle_error("cannot start the tenant delete on the bus", error))?;
    match (&tenant, &fence) {
        (None, None) => return Err(not_found("tenant", &id)),
        (Some(record), _) => {
            if let Err(error) = app.store.remove_tenant(&id).await {
                // Only a refusal proves the tenant stays. After any other
                // error the record may be gone, so the delete keeps the tenant.
                if let (minga_state::StateError::Conflict(_), Some(fence)) = (&error, fence) {
                    match bus.abort_tenant_delete(&id, fence).await {
                        // A manager that started while the tenant was held
                        // skipped its quotas.
                        Ok(()) => {
                            if let Err(error) = configure_tenant_bus(&app, record).await {
                                tracing::warn!(tenant = %id, %error, "released a refused tenant delete, but cannot apply the tenant's quotas");
                            }
                        }
                        Err(abort) => {
                            tracing::warn!(tenant = %id, error = %abort, "cannot release a refused tenant delete on the bus; delete the tenant again to retry");
                        }
                    }
                }
                return Err(error.into());
            }
        }
        (None, Some(_)) => {}
    }
    if let Some(fence) = fence {
        bus.delete_tenant_incarnation(&id, fence)
            .await
            .map_err(|error| match error {
                minga_bus::BusError::Fenced(message) => conflict(message),
                error => ApiError::Unavailable(format!(
                    "tenant {id} was removed but its bus resources were not: {error}; delete it again to retry"
                )),
            })?;
    }
    Ok(StatusCode::NO_CONTENT)
}

/// `GET /v{version}/audit` — list only the authenticated tenant's audit trail.
pub async fn list_audit(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<AuditQuery>,
) -> ApiResult<Json<Vec<AuditRecord>>> {
    let tenant_id = tenant_scope(&caller)?;
    let bus = app
        .bus
        .as_ref()
        .ok_or_else(|| ApiError::Unavailable("tenant audit service is not configured".into()))?;
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    let records = bus
        .list_audit(tenant_id, limit)
        .await
        .map_err(|error| ApiError::Unavailable(format!("tenant audit query failed: {error}")))?;
    Ok(Json(records))
}

#[derive(Debug, Deserialize)]
pub(crate) struct AgentUsageQuery {
    customer: Option<String>,
    since_unix_ms: Option<u64>,
    limit: Option<usize>,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(crate) enum AgentUsageResponse {
    Tenant { events: Vec<UsageEvent> },
    Cluster { tenants: Vec<TenantUsageTotal> },
}

#[derive(Serialize)]
pub(crate) struct TenantUsageTotal {
    tenant_id: String,
    #[serde(flatten)]
    totals: UsageTotals,
}

/// `GET /v{version}/agent/usage` — tenant events or operator totals.
///
/// Tenant identity is resolved from the authenticated caller, never from a
/// query parameter. Cluster operators receive aggregates without task,
/// customer, or request-level data.
pub(crate) async fn agent_usage(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<AgentUsageQuery>,
) -> ApiResult<Json<AgentUsageResponse>> {
    let bus = app
        .bus
        .as_ref()
        .ok_or_else(|| ApiError::Unavailable("agent usage service is not configured".into()))?;
    let since_unix_ms = query.since_unix_ms.unwrap_or(0);
    if caller.cluster_operator {
        if query.customer.is_some() {
            return Err(bad_request(
                "cluster operators can query tenant totals only, not customer usage",
            ));
        }
        let tenants = bus
            .usage_totals(since_unix_ms)
            .await
            .map_err(|error| ApiError::Unavailable(format!("agent usage query failed: {error}")))?
            .into_iter()
            .map(|(tenant_id, totals)| TenantUsageTotal { tenant_id, totals })
            .collect();
        return Ok(Json(AgentUsageResponse::Cluster { tenants }));
    }

    let tenant_id = tenant_scope(&caller)?;
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    let mut events = bus
        .usage_events(tenant_id, since_unix_ms, query.customer.as_deref(), limit)
        .await
        .map_err(|error| ApiError::Unavailable(format!("agent usage query failed: {error}")))?;
    events.truncate(limit);
    Ok(Json(AgentUsageResponse::Tenant { events }))
}
#[derive(Debug, Deserialize)]
pub(crate) struct AgentEventsQuery {
    limit: Option<usize>,
}

#[derive(Serialize)]
pub(crate) struct TenantEventSummary {
    subject: String,
    observed_at_unix_ms: u64,
    payload_size_bytes: usize,
}

/// `GET /v{version}/agent/events` — bounded tenant event metadata.
pub(crate) async fn agent_events(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<AgentEventsQuery>,
) -> ApiResult<Json<Vec<TenantEventSummary>>> {
    let tenant_id = tenant_scope(&caller)?;
    let bus = app
        .bus
        .as_ref()
        .ok_or_else(|| ApiError::Unavailable("tenant event service is not configured".into()))?;
    let limit = query.limit.unwrap_or(100).clamp(1, 200);
    let events = bus
        .tenant_event_history(tenant_id, limit)
        .await
        .map_err(|_| ApiError::Unavailable("tenant event query failed".into()))?;
    Ok(Json(
        events
            .into_iter()
            .filter(|event| {
                event
                    .subject
                    .starts_with(&format!("minga.{tenant_id}.task."))
            })
            .map(|event| TenantEventSummary {
                subject: event.subject,
                observed_at_unix_ms: event.timestamp,
                payload_size_bytes: event.payload.len(),
            })
            .collect(),
    ))
}

/// `GET /minga/audit` — list the cluster audit trail for operators.
pub async fn list_cluster_audit(
    State(app): State<Arc<AppState>>,
    Query(query): Query<AuditQuery>,
) -> ApiResult<Json<Vec<AuditRecord>>> {
    let bus = app
        .bus
        .as_ref()
        .ok_or_else(|| ApiError::Unavailable("tenant audit service is not configured".into()))?;
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    let mut records = Vec::new();
    for tenant in app.store.list_tenants().await? {
        records.extend(bus.list_audit(&tenant.id, limit).await.map_err(|error| {
            ApiError::Unavailable(format!("tenant audit query failed: {error}"))
        })?);
    }
    records.sort_by(|left, right| {
        right
            .occurred_at_unix
            .cmp(&left.occurred_at_unix)
            .then_with(|| left.tenant_id.cmp(&right.tenant_id))
    });
    records.truncate(limit);
    Ok(Json(records))
}

#[derive(Debug, Deserialize)]
pub struct AuditQuery {
    limit: Option<usize>,
}
fn task_status_for_api<'a>(
    app: &AppState,
    task: &Task,
    statuses: &'a HashMap<String, HashMap<String, TaskStatusReport>>,
) -> Option<Cow<'a, TaskStatusReport>> {
    if let Some(report) = statuses
        .get(&task.tenant_id)
        .and_then(|tenant_statuses| tenant_statuses.get(&task.id))
        .filter(|report| report.task_id == task.id && report.node_id == task.node_id)
    {
        return Some(Cow::Borrowed(report));
    }
    app.bus.as_ref().map(|_| {
        Cow::Owned(TaskStatusReport {
            task_id: task.id.clone(),
            node_id: task.node_id,
            state: TaskActualState::Starting,
            container_id: None,
            observed_at: 0,
            restarts: 0,
            last_error: None,
            last_exit_code: None,
            running_since_unix: None,
        })
    })
}

// ---------------------------------------------------------------------------
// State backup and restore
// ---------------------------------------------------------------------------

/// `GET /v{version}/state` — export the whole cluster's desired state, every
/// tenant's included (see `docs/backup.md`). The route admits only a cluster
/// operator holding the admin role.
pub async fn export_state(
    State(app): State<Arc<AppState>>,
) -> ApiResult<Json<minga_state::StateSnapshot>> {
    Ok(Json(app.store.export().await?))
}

/// `error`, naming the import's earlier `written` objects when there are any.
fn partial_import(written: &[String], error: crate::error::ApiError) -> crate::error::ApiError {
    if written.is_empty() {
        return error;
    }
    minga_state::StateError::PartialImport {
        written: written.to_vec(),
        error: Box::new(minga_state::StateError::BadSnapshot(error.to_string())),
    }
    .into()
}

/// Query of `POST /v{version}/state`.
#[derive(serde::Deserialize)]
pub struct ImportQuery {
    #[serde(default)]
    overwrite: bool,
}

/// `POST /v{version}/state` — import a snapshot of any number of tenants; 409
/// when a service already exists unless `?overwrite=true`. Same callers as
/// [`export_state`].
pub async fn import_state(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(q): Query<ImportQuery>,
    Json(mut body): Json<serde_json::Value>,
) -> ApiResult<Json<serde_json::Value>> {
    // Check the version before the shape: a newer file may not parse as ours.
    // Older versions the store migrates on import are accepted.
    let oldest = minga_state::codec::V2_FORMAT_VERSION;
    let want = minga_state::codec::FORMAT_VERSION;
    let version = match body.get("format_version").and_then(|v| v.as_u64()) {
        Some(v) if (u64::from(oldest)..=u64::from(want)).contains(&v) => v,
        other => {
            return Err(bad_request(format!(
                "snapshot has format version {}, this build reads {oldest} to {want}",
                other.map_or("none".to_string(), |v| v.to_string())
            )))
        }
    };
    // v9 snapshots always carry capabilities, so an omitted one means none,
    // as in the agent label; only older ones get the migration's `env`.
    if version > u64::from(minga_state::codec::V8_FORMAT_VERSION) {
        // Serde decodes arrays by position, so non-objects would skip this.
        fn deny_omitted(service: &mut serde_json::Value) -> Result<(), String> {
            let service = service
                .as_object_mut()
                .ok_or_else(|| "each service must be a JSON object".to_owned())?;
            if let Some(agent) = service.get_mut("agent").filter(|a| !a.is_null()) {
                crate::translate::deny_omitted_capabilities(agent)?;
            }
            match service.get_mut("previous") {
                Some(previous) if !previous.is_null() => deny_omitted(previous),
                _ => Ok(()),
            }
        }
        if let Some(services) = body.get_mut("services").and_then(|s| s.as_array_mut()) {
            for service in services {
                deny_omitted(service).map_err(bad_request)?;
            }
        }
    }
    let mut snapshot: minga_state::StateSnapshot = serde_json::from_value(body)?;
    // Every resource belongs to a tenant that exists here or comes in the file.
    let owners: BTreeSet<String> = snapshot
        .services
        .iter()
        .map(|resource| &resource.tenant_id)
        .chain(snapshot.networks.iter().map(|resource| &resource.tenant_id))
        .chain(snapshot.volumes.iter().map(|resource| &resource.tenant_id))
        .chain(snapshot.secrets.iter().map(|resource| &resource.tenant_id))
        .chain(snapshot.configs.iter().map(|resource| &resource.tenant_id))
        .cloned()
        .collect();
    for owner in &owners {
        if owner != DEFAULT_TENANT_ID
            && !snapshot.tenants.iter().any(|tenant| tenant.id == *owner)
            && app.store.get_tenant(owner).await?.is_none()
        {
            return Err(not_found("tenant", owner));
        }
    }
    for tenant in &snapshot.tenants {
        tenant.validate().map_err(bad_request)?;
        // One bad key would make every later revocation claim fail to sign.
        for key in &tenant.nats_revoked_user_public_keys {
            nkeys::KeyPair::from_public_key(key).map_err(|error| {
                bad_request(format!(
                    "tenant {}: invalid revoked NATS user public key: {error}",
                    tenant.id
                ))
            })?;
        }
    }

    for service in &snapshot.services {
        // The same admission checks as a deploy, so a bad agent is refused
        // here instead of crash-looping on its node. Rollback targets in
        // `previous` are checked too, secrets and route secrets included.
        let mut secret_ids = Vec::new();
        let mut spec = Some(service);
        while let Some(current) = spec {
            if let Some(agent) = &current.agent {
                crate::translate::check_agent(agent)
                    .map_err(|e| bad_request(format!("service '{}': {e}", service.id)))?;
            }
            current
                .check_agent_egress()
                .map_err(|e| bad_request(format!("service '{}': {e}", service.id)))?;
            current
                .check_hardening()
                .map_err(|e| bad_request(format!("service '{}': {e}", service.id)))?;
            // Under the owner: a rollback revision's own tenant is the file's word.
            check_tenant_binds(&app, &service.tenant_id, current)?;
            if let Some(policy) = &current.egress {
                crate::translate::check_egress_policy(policy).map_err(|e| {
                    bad_request(format!(
                        "service '{}': invalid egress policy: {e}",
                        service.id
                    ))
                })?;
            }
            secret_ids.extend(
                current
                    .secrets
                    .iter()
                    .map(|reference| reference.secret_id.as_str()),
            );
            secret_ids.extend(current.egress.iter().flat_map(|policy| policy.secret_ids()));
            spec = current.previous.as_deref();
        }
        for secret_id in secret_ids {
            let in_snapshot = snapshot
                .secrets
                .iter()
                .any(|secret| secret.id == secret_id && secret.tenant_id == service.tenant_id);
            let in_store = app
                .store
                .get_secret(secret_id)
                .await?
                .is_some_and(|secret| secret.tenant_id == service.tenant_id);
            if !in_snapshot && !in_store {
                return Err(not_found("secret", secret_id));
            }
        }
        for network_id in &service.networks {
            let in_snapshot = snapshot
                .networks
                .iter()
                .any(|network| network.id == *network_id && network.tenant_id == service.tenant_id);
            let in_store = app
                .store
                .get_network(network_id)
                .await?
                .is_some_and(|network| network.tenant_id == service.tenant_id);
            if !in_snapshot && !in_store {
                return Err(not_found("network", network_id));
            }
        }
    }
    // The restored keys are published from this replica's state, which only the
    // leader has applied through its own writes (a follower may not have
    // applied what it forwarded), so refuse before anything is written.
    let default_record = snapshot
        .tenants
        .iter()
        .find(|t| t.id == DEFAULT_TENANT_ID)
        .cloned();
    // Any tenant of the file may carry keys: a new one stores them as created.
    let publishes_revocations = snapshot
        .tenants
        .iter()
        .any(|tenant| !tenant.nats_revoked_user_public_keys.is_empty())
        && app.nats_credential_issuer.is_some()
        && app.bus.is_some();
    if publishes_revocations && !app.store.is_leader().await {
        return Err(ApiError::Unavailable(
            "a state file with revoked NATS user keys must be imported on the Raft leader; \
             nothing was written"
                .into(),
        ));
    }
    // A snapshot the store refuses must create no tenant and audit nothing.
    app.store.check_import(&snapshot, q.overwrite).await?;
    let mut provisioned = Vec::new();
    {
        let _lifecycle = app.tenant_lifecycle.lock().await;
        for tenant in &snapshot.tenants {
            // Existing tenants keep their record.
            if tenant.id == DEFAULT_TENANT_ID
                || app
                    .store
                    .get_tenant(&tenant.id)
                    .await
                    .map_err(|error| partial_import(&provisioned, error.into()))?
                    .is_some()
            {
                continue;
            }
            let mut tenant = tenant.clone();
            // A new incarnation on this cluster's bus, never the file's.
            tenant.generation = rand::random::<u64>() | 1;
            provision_tenant(&app, &caller.name, &tenant)
                .await
                .map_err(|error| partial_import(&provisioned, error))?;
            provisioned.push(format!("tenant {}", tenant.id));
            // Stored with the tenant, so a stop before the publish below still
            // gets them published by the leader probe.
            if publishes_revocations && !tenant.nats_revoked_user_public_keys.is_empty() {
                app.nats_revocations_stale
                    .store(true, std::sync::atomic::Ordering::Release);
            }
        }
    }
    // The store must not create a tenant that skipped the bus claim above.
    snapshot
        .tenants
        .retain(|tenant| tenant.id == DEFAULT_TENANT_ID);
    for owner in &owners {
        append_tenant_audit(
            &app,
            owner,
            &caller.name,
            "state.import.requested",
            "/state",
        )
        .await
        .map_err(|error| partial_import(&provisioned, error))?;
    }
    let services = snapshot.services.len();
    let imported = app.store.import(snapshot, q.overwrite).await;
    // What the store wrote reaches the bus and the credential resolver too, and
    // a stop partway leaves some of it written: finish what was committed.
    let mut unfinished = Vec::new();
    if matches!(
        imported,
        Ok(_) | Err(minga_state::StateError::PartialImport { .. })
    ) {
        // The quota the import wrote, not a read of this replica: a follower
        // may not have applied the write it forwarded. The store writes it last
        // and names it, so a stop before that leaves the old quota in place.
        let quota_written = match &imported {
            Ok(_) => true,
            Err(minga_state::StateError::PartialImport { written, .. }) => {
                written.contains(&format!("tenant {DEFAULT_TENANT_ID}"))
            }
            Err(_) => false,
        };
        if let Some(default) = default_record.filter(|_| quota_written && app.bus.is_some()) {
            if let Err(error) = configure_tenant_bus(&app, &default).await {
                unfinished.push(format!(
                    "the default tenant's quota was not applied to its bus streams ({error}); \
                     update the tenant to apply it"
                ));
            }
        }
        if publishes_revocations {
            let guard = NODE_CREDENTIALS.lock().await;
            if let Err(error) = publish_nats_revocations(&app, &guard).await {
                // The leader probe publishes again within a tick.
                app.nats_revocations_stale
                    .store(true, std::sync::atomic::Ordering::Release);
                unfinished.push(format!(
                    "the revoked NATS user keys were not published ({error}); the leader retries \
                     every second"
                ));
            }
        }
    }
    let written = match imported {
        Ok(written) => provisioned.into_iter().chain(written).collect::<Vec<_>>(),
        Err(minga_state::StateError::PartialImport { written, error }) => {
            let error = if unfinished.is_empty() {
                error
            } else {
                Box::new(minga_state::StateError::BadSnapshot(format!(
                    "{error}; also unfinished: {}",
                    unfinished.join("; ")
                )))
            };
            return Err(minga_state::StateError::PartialImport {
                written: provisioned.into_iter().chain(written).collect(),
                error,
            }
            .into());
        }
        Err(error) => return Err(partial_import(&provisioned, error.into())),
    };
    if !unfinished.is_empty() {
        return Err(ApiError::Unavailable(format!(
            "the import is committed, do not undo it: it wrote {}; but {}. Import the same \
             file again with overwrite to try again",
            written.join(", "),
            unfinished.join("; ")
        )));
    }
    tracing::info!(
        actor = %caller.name,
        tenants = ?owners,
        services,
        overwrite = q.overwrite,
        "cluster state imported via API"
    );
    Ok(ok_message(format!("imported {services} service(s)")))
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

/// Extracts label filters from a filters map.
fn label_filters(filters: &Filters) -> Vec<String> {
    filters.get("label").cloned().unwrap_or_default()
}

/// Checks if a name matches any of the name filters.
fn name_matches(name: &str, filters: &[String]) -> bool {
    filters.is_empty() || filters.iter().any(|f| f == name)
}

/// The IDs `tenant_id`'s object called `given` can have: `given` itself (a
/// legacy bare ID, or an ID a client read back from the API) or the ID a new
/// object of that name gets (`Tenant::object_id`). The caller keeps only a
/// record its own tenant owns, so another tenant's object of the same name is
/// indistinguishable from none.
fn id_candidates(tenant_id: &str, given: &str) -> Vec<String> {
    let qualified = Tenant::object_id(tenant_id, given);
    if qualified == given {
        vec![given.to_owned()]
    } else {
        vec![given.to_owned(), qualified]
    }
}

async fn find_service(
    app: &AppState,
    tenant_id: &str,
    given: &str,
) -> ApiResult<Option<StateService>> {
    for id in id_candidates(tenant_id, given) {
        if let Some(found) = app.store.get_service(&id).await? {
            if found.tenant_id == tenant_id {
                return Ok(Some(found));
            }
        }
    }
    Ok(None)
}

async fn find_network(
    app: &AppState,
    tenant_id: &str,
    given: &str,
) -> ApiResult<Option<minga_state::types::Network>> {
    for id in id_candidates(tenant_id, given) {
        if let Some(found) = app.store.get_network(&id).await? {
            if found.tenant_id == tenant_id {
                return Ok(Some(found));
            }
        }
    }
    Ok(None)
}

async fn find_secret(
    app: &AppState,
    tenant_id: &str,
    given: &str,
) -> ApiResult<Option<minga_state::types::Secret>> {
    for id in id_candidates(tenant_id, given) {
        if let Some(found) = app.store.get_secret(&id).await? {
            if found.tenant_id == tenant_id {
                return Ok(Some(found));
            }
        }
    }
    Ok(None)
}

async fn find_config(
    app: &AppState,
    tenant_id: &str,
    given: &str,
) -> ApiResult<Option<minga_state::types::Config>> {
    for id in id_candidates(tenant_id, given) {
        if let Some(found) = app.store.get_config(&id).await? {
            if found.tenant_id == tenant_id {
                return Ok(Some(found));
            }
        }
    }
    Ok(None)
}

/// The ID of the caller's own declared secret `given`. One answer for a
/// secret that is absent and one that only another tenant has.
async fn declared_secret_id(app: &AppState, tenant_id: &str, given: &str) -> ApiResult<String> {
    match find_secret(app, tenant_id, given).await? {
        Some(secret) => Ok(secret.id),
        None => Err(bad_request(format!(
            "secret `{given}` is not declared; create its metadata and provision it on eligible nodes first"
        ))),
    }
}

/// Checks that every secret a stored service names, in `secrets` or an egress
/// route, is declared by the caller's tenant. The IDs are already resolved.
async fn check_service_secrets(
    app: &AppState,
    tenant_id: &str,
    svc: &StateService,
) -> ApiResult<()> {
    let egress_secrets = svc.egress.iter().flat_map(|policy| policy.secret_ids());
    for secret_id in svc
        .secrets
        .iter()
        .map(|reference| reference.secret_id.as_str())
        .chain(egress_secrets)
    {
        declared_secret_id(app, tenant_id, secret_id).await?;
    }
    Ok(())
}

/// Rewrites every network, secret and egress route secret a service names, as
/// a client wrote it (a name or an ID), to the ID of the caller's own object.
/// A network or secret the caller's tenant does not have is refused, whether
/// it is absent or another tenant's.
async fn resolve_service_references(
    app: &AppState,
    tenant_id: &str,
    svc: &mut StateService,
) -> ApiResult<()> {
    for network_id in &mut svc.networks {
        let given = network_id.clone();
        let network = find_network(app, tenant_id, &given)
            .await?
            .ok_or_else(|| not_found("network", &given))?;
        *network_id = network.id;
    }
    for reference in &mut svc.secrets {
        reference.secret_id = declared_secret_id(app, tenant_id, &reference.secret_id).await?;
    }
    if let Some(policy) = svc.egress.as_mut() {
        for secret_id in policy.secret_ids_mut() {
            *secret_id = declared_secret_id(app, tenant_id, secret_id).await?;
        }
    }
    Ok(())
}

/// Deploy-time hard failure: rejects a service that would get zero tasks
/// (no eligible node, or no free capacity) instead of letting the deploy
/// succeed silently. Replicated services scaled to 0 always pass.
///
/// On update, `updating` excludes the service's own current tasks from
/// capacity accounting — they are replaced, so their resources free up.
async fn ensure_placeable(
    app: &AppState,
    svc: &StateService,
    updating: Option<&str>,
) -> ApiResult<()> {
    let nodes = app.store.list_nodes().await?;
    let services = app.store.list_services().await?;
    if let Err(error) = validate_ingress_ports(svc, &services, &nodes) {
        return Err(conflict(error));
    }
    let statuses = app.task_statuses().await?;
    let all_tasks: Vec<_> = app
        .store
        .list_tasks()
        .await?
        .into_iter()
        .map(|task| {
            let status = statuses
                .get(&task.tenant_id)
                .and_then(|tenant_statuses| tenant_statuses.get(&task.id));
            minga_scheduler::task_with_actual_status(task, status)
        })
        .collect();
    let networks = app.store.list_networks().await?;
    let tasks: Vec<_> = match updating {
        Some(id) => all_tasks
            .into_iter()
            .filter(|t| t.service_id != id)
            .collect(),
        None => all_tasks,
    };
    let tenants = app.store.list_tenants().await?;
    let placement_nodes: Vec<_> = nodes
        .iter()
        .filter(|node| tenants.len() < 2 || node.role != minga_state::types::NodeRole::Manager)
        .cloned()
        .collect();
    minga_scheduler::check_placeable(svc, &placement_nodes, &tasks, &networks, unix_now()).map_err(
        |_| conflict("service cannot be placed with current cluster capacity or constraints"),
    )
}

fn validate_ingress_ports(
    service: &StateService,
    services: &[StateService],
    nodes: &[ClusterNode],
) -> Result<(), String> {
    // The state machine applies the same rule at commit; this is the early,
    // readable rejection. Host-mode clashes on one node are placement's job.
    if minga_state::types::published_port_conflict(service, services).is_some() {
        return Err("published port conflicts with another cluster service".to_owned());
    }
    // An ingress port opens on every node of the service's tenant — the
    // scheduler's ingress fan-out is per-tenant — so only a same-tenant
    // node's reservation may block it. A port another tenant reserved on
    // its own node never sees this service's traffic.
    for port in &service.ports {
        let Some(published) = port.published else {
            continue;
        };
        if port.mode != minga_state::types::PortMode::Ingress {
            continue;
        }
        for node in nodes
            .iter()
            .filter(|node| node.tenant_id == service.tenant_id)
        {
            if node.reserved_ports.iter().any(|reserved| {
                reserved.port == published && reserved.protocol.eq_ignore_ascii_case(&port.protocol)
            }) {
                return Err("ingress port is reserved on a cluster node".to_owned());
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Ping / Version / Info
// ---------------------------------------------------------------------------

/// `GET /_ping` — health check. Returns `OK` with `text/plain`.
pub async fn ping() -> &'static str {
    "OK"
}

/// `GET /v{version}/version` — version info.
pub async fn get_version() -> Json<models::VersionInfo> {
    Json(translate::version_info())
}

/// Returns the running Minga build and the persisted/local Raft observations.
pub async fn get_cluster_diagnostics(
    State(app): State<Arc<AppState>>,
) -> Json<models::ClusterDiagnostics> {
    Json(models::ClusterDiagnostics {
        server_version: models::MINGA_VERSION.to_owned(),
        build_revision: models::MINGA_GIT_COMMIT.map(str::to_owned),
        api_version: models::API_VERSION.to_owned(),
        state_format_version: minga_state::codec::FORMAT_VERSION,
        raft: app.store.raft_diagnostics().await,
    })
}

/// `GET /v{version}/info` — system info.
pub async fn get_info(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
) -> ApiResult<Json<models::SystemInfo>> {
    let tenant_id = caller.tenant_id();
    let node_id = app.store.node_id();
    let is_leader = app.store.is_leader().await;

    let nodes = app.store.list_nodes().await?;
    let services: Vec<_> = app
        .store
        .list_services()
        .await?
        .into_iter()
        .filter(|service| tenant_id.is_none_or(|tenant_id| service.tenant_id == tenant_id))
        .collect();
    let tasks: Vec<_> = app
        .store
        .list_tasks()
        .await?
        .into_iter()
        .filter(|task| tenant_id.is_none_or(|tenant_id| task.tenant_id == tenant_id))
        .collect();
    let statuses = app.task_statuses().await?;

    let running = tasks
        .iter()
        .filter(|task| {
            statuses
                .get(&task.tenant_id)
                .and_then(|tenant_statuses| tenant_statuses.get(&task.id))
                .is_some_and(|status| {
                    status.node_id == task.node_id
                        && status.state == minga_bus::TaskActualState::Running
                })
        })
        .count();

    let manager_count = if is_leader { 1 } else { 0 };

    let addr = nodes
        .iter()
        .find(|n| n.id == node_id)
        .map(|n| n.address.clone())
        .unwrap_or_default();

    let stats = translate::ClusterStats {
        node_id,
        node_addr: addr,
        is_leader,
        total_nodes: nodes.len(),
        manager_count,
        running_tasks: running,
        total_tasks: tasks.len(),
        services_count: services.len(),
    };

    Ok(Json(translate::system_info(&stats)))
}

// ---------------------------------------------------------------------------
// Nodes
// ---------------------------------------------------------------------------

/// `GET /v{version}/nodes` — list all nodes.
pub async fn list_nodes(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<models::NodeListQuery>,
) -> ApiResult<Json<Vec<models::Node>>> {
    let filters = models::parse_filters(query.filters.as_deref());
    let label_filters = label_filters(&filters);
    let my_id = app.store.node_id();
    let is_leader = app.store.is_leader().await;
    let leader_id = app.store.current_leader().await;

    let nodes = app.store.list_nodes().await?;
    let result: Vec<models::Node> = nodes
        .iter()
        .filter(|node| {
            caller
                .tenant_id()
                .is_none_or(|tenant_id| node.tenant_id == tenant_id)
        })
        .filter(|node| models::labels_match(&node.labels, &label_filters))
        .map(|node| {
            translate::node_to_docker(
                node,
                Some(node.id) == leader_id || (node.id == my_id && is_leader),
            )
        })
        .collect();

    Ok(Json(result))
}

/// `GET /v{version}/nodes/{id}` — inspect a node in the caller's tenant.
pub async fn get_node(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<Json<models::Node>> {
    let nodes = app.store.list_nodes().await?;
    let leader_id = app.store.current_leader().await;

    let node = nodes
        .iter()
        .find(|node| {
            (node.id.to_string() == id || node.address == id)
                && caller
                    .tenant_id()
                    .is_none_or(|tenant_id| node.tenant_id == tenant_id)
        })
        .ok_or_else(|| not_found("node", &id))?;

    let is_leader = Some(node.id) == leader_id;
    Ok(Json(translate::node_to_docker(node, is_leader)))
}

/// `POST /v{version}/nodes` — register a node out-of-band (Minga extension).
pub async fn create_node(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<models::NodeCreateRequest>,
) -> ApiResult<(StatusCode, Json<models::Node>)> {
    if req.address.trim().is_empty() {
        return Err(bad_request("node address must not be empty"));
    }
    let tenant_id = req
        .tenant_id
        .unwrap_or_else(|| minga_state::types::DEFAULT_TENANT_ID.to_owned());
    minga_state::types::Tenant::validate_id(&tenant_id).map_err(bad_request)?;
    if app.store.get_tenant(&tenant_id).await?.is_none() {
        return Err(not_found("tenant", &tenant_id));
    }

    let nodes = app.store.list_nodes().await?;
    let id = match req.id {
        Some(id) => {
            if nodes.iter().any(|n| n.id == id) {
                return Err(conflict(format!("node {id} already exists")));
            }
            id
        }
        None => nodes.iter().map(|n| n.id).max().unwrap_or(0) + 1,
    };
    // The scheduler gives every node an address in the WireGuard mesh subnet
    // by its ID; a node without one could not be projected.
    if let Err(error) = minga_net::overlay::mesh_node_ip(id) {
        return Err(bad_request(format!(
            "node ID {id} has no address in the WireGuard mesh subnet: {error}"
        )));
    }
    if nodes.iter().any(|n| n.address == req.address) {
        return Err(conflict(format!(
            "node address {} is already registered",
            req.address
        )));
    }

    let node = ClusterNode {
        id,
        address: req.address,
        labels: req.labels,
        status: MingaNodeStatus::Active,
        capacity: ResourceSpec {
            cpus: req.cpus.unwrap_or(1.0),
            memory_bytes: req.memory_bytes.unwrap_or(0),
            gpus: req.gpus.unwrap_or(0),
        },
        wg_public_key: None,
        wg_endpoint: None,
        overlay_ip: None,
        tenant_id,
        // Operator-registered nodes carry no lease: they stay eligible
        // until explicitly removed or drained.
        last_seen_unix: None,
        role: Default::default(),
        reserved_ports: Vec::new(),
        nats_user_public_key: None,
    };
    append_tenant_audit(
        &app,
        &node.tenant_id,
        &caller.name,
        "node.create.requested",
        &format!("/nodes/{}", node.id),
    )
    .await?;
    app.store.upsert_node(node.clone()).await?;
    tracing::info!(node = id, address = %node.address, "node registered via API");

    let is_leader = app.store.current_leader().await == Some(id);
    Ok((
        StatusCode::CREATED,
        Json(translate::node_to_docker(&node, is_leader)),
    ))
}

/// Serializes join-token issue, node removal and revocation publishing. Each
/// reads a node's NATS key or the revocation list and then writes; interleaved,
/// a removal can miss a freshly issued key or an older account claim can
/// overwrite a newer one and un-revoke a user.
/// shortcut: process-local; revocation runs only on the Raft leader, so move
/// this into Raft if credential issuance ever runs on followers.
pub(crate) static NODE_CREDENTIALS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// `POST /minga/nodes/{id}/join-token` — mint a tenant-bound token and NATS credentials.
pub async fn issue_node_join_token(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path(id): Path<String>,
) -> ApiResult<Json<models::NodeJoinToken>> {
    let node_id = id.parse::<u64>().map_err(|_| not_found("node", &id))?;
    let credentials_guard = NODE_CREDENTIALS.lock().await;
    let node = app
        .store
        .get_node(node_id)
        .await?
        .ok_or_else(|| not_found("node", &id))?;
    let key = app.join_token_key.as_ref().ok_or_else(|| {
        crate::error::ApiError::Unavailable("node join-token signer is not configured".into())
    })?;
    let issuer = app.nats_credential_issuer.as_ref().ok_or_else(|| {
        crate::error::ApiError::Unavailable("tenant NATS signer is not configured".into())
    })?;
    append_tenant_audit(
        &app,
        &node.tenant_id,
        &caller.name,
        "node.join-token.issue.requested",
        &format!("/nodes/{}", node.id),
    )
    .await?;
    let issued_at = unix_now();
    if let Some(previous_key) = node.nats_user_public_key.as_deref() {
        revoke_nats_user(&app, previous_key, &credentials_guard).await?;
    }
    let (user_public_key, credentials) =
        issuer.issue(&node.tenant_id, node.id).map_err(internal)?;
    let expires_at = issued_at.saturating_add(15 * 60);
    let token = key
        .issue(node.id, node.tenant_id.clone(), issued_at, expires_at)
        .map_err(|error| internal(error.to_string()))?;
    app.store
        .set_node_nats_user_public_key(node.id, Some(user_public_key))
        .await?;
    tracing::info!(
        node = node.id,
        tenant = %node.tenant_id,
        expires_at,
        "node join token and NATS credentials issued"
    );
    Ok(Json(models::NodeJoinToken {
        node_id: node.id,
        tenant_id: node.tenant_id,
        expires_at,
        token,
        credentials,
    }))
}

/// `DELETE /v{version}/nodes/{id}` — revoke bus identity before removing a node.
pub async fn remove_node(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let node_id = id.parse::<u64>().map_err(|_| not_found("node", &id))?;
    // Read the key under the lock so a concurrent join-token issue cannot
    // leave a key this removal never revokes.
    let credentials_guard = NODE_CREDENTIALS.lock().await;
    let node = app
        .store
        .get_node(node_id)
        .await?
        .ok_or_else(|| not_found("node", &id))?;
    append_tenant_audit(
        &app,
        &node.tenant_id,
        &caller.name,
        "node.remove.requested",
        &format!("/nodes/{node_id}"),
    )
    .await?;
    if let Some(public_key) = node.nats_user_public_key.as_deref() {
        revoke_nats_user(&app, public_key, &credentials_guard).await?;
    }
    app.store.remove_node(node_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

async fn revoke_nats_user(
    app: &AppState,
    public_key: &str,
    guard: &tokio::sync::MutexGuard<'_, ()>,
) -> ApiResult<()> {
    if !app.store.is_leader().await {
        return Err(crate::error::ApiError::Unavailable(
            "NATS credential revocation must run on the Raft leader".into(),
        ));
    }
    let issuer = app.nats_credential_issuer.as_ref().ok_or_else(|| {
        crate::error::ApiError::Unavailable("tenant NATS signer is not configured".into())
    })?;
    if app.bus.is_none() {
        return Err(crate::error::ApiError::Unavailable(
            "NATS revocation bus is not configured".into(),
        ));
    }
    issuer
        .validate_user_public_key(public_key)
        .map_err(internal)?;
    app.store
        .record_nats_user_revocation(public_key.to_owned())
        .await?;
    publish_nats_revocations(app, guard).await
}

/// Publishes the account claim carrying every revocation stored in Raft. The
/// leader also runs this when it takes over, so a manager whose resolver
/// lost the claim cannot accept a revoked node's credentials again.
/// One leader-probe tick: republish the revocations once per leadership term,
/// retrying on the next tick after a failure. Returns whether this term's
/// revocations are published.
pub(crate) async fn sync_nats_revocations(
    app: &AppState,
    is_leader: bool,
    published: bool,
) -> bool {
    if !is_leader || app.nats_credential_issuer.is_none() || app.bus.is_none() {
        return false;
    }
    use std::sync::atomic::Ordering;
    let stale = app.nats_revocations_stale.load(Ordering::Acquire);
    if published && !stale {
        return true;
    }
    let guard = NODE_CREDENTIALS.lock().await;
    // Cleared before publishing: a failure sets it again.
    app.nats_revocations_stale.store(false, Ordering::Release);
    match publish_nats_revocations(app, &guard).await {
        Ok(()) => true,
        Err(error) => {
            app.nats_revocations_stale.store(true, Ordering::Release);
            tracing::warn!(%error, "cannot republish NATS credential revocations; retrying");
            false
        }
    }
}

pub(crate) async fn publish_nats_revocations(
    app: &AppState,
    _guard: &tokio::sync::MutexGuard<'_, ()>,
) -> ApiResult<()> {
    let issuer = app.nats_credential_issuer.as_ref().ok_or_else(|| {
        crate::error::ApiError::Unavailable("tenant NATS signer is not configured".into())
    })?;
    let bus = app.bus.as_ref().ok_or_else(|| {
        crate::error::ApiError::Unavailable("NATS revocation bus is not configured".into())
    })?;
    let revoked_users = app
        .store
        .list_tenants()
        .await?
        .into_iter()
        .flat_map(|tenant| tenant.nats_revoked_user_public_keys)
        .collect::<Vec<_>>();
    if revoked_users.is_empty() {
        return Ok(());
    }
    let account_jwt = issuer
        .account_claim_with_revocations(&revoked_users, unix_now())
        .map_err(internal)?;
    bus.update_account_claim(&account_jwt)
        .await
        .map_err(|error| {
            crate::error::ApiError::Unavailable(format!(
                "cannot publish node credential revocation: {error}"
            ))
        })?;
    Ok(())
}
/// `POST /v{version}/nodes/{id}/update` — update labels and availability.
///
/// Only what Minga can honestly do is accepted: label replacement and
/// `active`/`drain` availability. Role is derived from Raft leadership and
/// names are `node-{id}`; requests to change either fail loudly.
pub async fn update_node(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
    Query(_query): Query<models::NodeUpdateQuery>,
    Json(spec): Json<models::NodeSpec>,
) -> ApiResult<Json<models::Node>> {
    let nodes = app.store.list_nodes().await?;
    let mut node = nodes
        .into_iter()
        .find(|n| n.id.to_string() == id || n.address == id)
        .ok_or_else(|| not_found("node", &id))?;

    let is_leader = app.store.current_leader().await == Some(node.id);
    let current_role = if is_leader { "manager" } else { "worker" };
    if !spec.Role.is_empty() && spec.Role != current_role {
        return Err(conflict(format!(
            "changing node role ({current_role} → {}) is not supported",
            spec.Role
        )));
    }
    if let Some(name) = &spec.Name {
        let current = format!("node-{}", node.id);
        if *name != current {
            return Err(bad_request(format!(
                "renaming nodes is not supported (current name: {current})"
            )));
        }
    }

    node.status = match spec.Availability.as_str() {
        "" | "active" => MingaNodeStatus::Active,
        "drain" => MingaNodeStatus::Draining,
        "pause" => {
            return Err(bad_request(
                "pause availability is not supported: Minga has no pause semantics, use drain",
            ));
        }
        other => return Err(bad_request(format!("unknown availability {other:?}"))),
    };
    node.labels = spec.Labels;

    append_tenant_audit(
        &app,
        &node.tenant_id,
        &caller.name,
        "node.update.requested",
        &format!("/nodes/{}", node.id),
    )
    .await?;
    app.store.upsert_node(node.clone()).await?;
    tracing::info!(node = node.id, status = ?node.status, "node updated via API");

    Ok(Json(translate::node_to_docker(&node, is_leader)))
}

// ---------------------------------------------------------------------------
// Services
// ---------------------------------------------------------------------------

/// `GET /v{version}/services` — list services.
pub async fn list_services(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<models::ServiceListQuery>,
) -> ApiResult<Json<Vec<models::Service>>> {
    let filters = models::parse_filters(query.filters.as_deref());
    let label_filters = label_filters(&filters);
    let name_filters = filters.get("name").cloned().unwrap_or_default();
    let id_filters = filters.get("id").cloned().unwrap_or_default();

    let tenant_id = tenant_scope(&caller)?;
    let services: Vec<_> = app
        .store
        .list_services()
        .await?
        .into_iter()
        .filter(|service| service.tenant_id == tenant_id)
        .collect();
    let tasks: Vec<_> = app
        .store
        .list_tasks()
        .await?
        .into_iter()
        .filter(|task| task.tenant_id == tenant_id)
        .collect();
    let statuses = app.task_statuses().await?;
    let networks: Vec<_> = app
        .store
        .list_networks()
        .await?
        .into_iter()
        .filter(|network| network.tenant_id == tenant_id)
        .collect();

    let result: Vec<models::Service> = services
        .iter()
        .filter(|s| {
            // Label filter: state labels first, MINGA_STACK env as fallback.
            let labels_ok = if label_filters.is_empty() {
                true
            } else {
                let mut pseudo_labels = s.labels.clone();
                if pseudo_labels.is_empty() {
                    if let Some(stack) = s.env.get("MINGA_STACK") {
                        pseudo_labels
                            .insert("com.docker.stack.namespace".to_string(), stack.clone());
                    }
                }
                models::labels_match(&pseudo_labels, &label_filters)
            };
            let name_ok = name_matches(&s.name, &name_filters);
            let id_ok =
                id_filters.is_empty() || id_filters.iter().any(|f| f == &s.id || f == &s.name);
            labels_ok && name_ok && id_ok
        })
        .map(|s| {
            let mut docker_svc = translate::service_to_docker(s);
            docker_svc.TaskList = tasks
                .iter()
                .filter(|task| task.service_id == s.id)
                .map(|task| {
                    let actual = task_status_for_api(&app, task, &statuses);
                    translate::task_to_docker(task, actual.as_deref(), &networks)
                })
                .collect();
            docker_svc
        })
        .collect();

    Ok(Json(result))
}

/// Every API write that carries a service passes the mount rules (ADR 0008 §8).
fn check_tenant_binds(
    app: &AppState,
    tenant_id: &str,
    service: &minga_state::types::Service,
) -> ApiResult<()> {
    app.store
        .check_tenant_binds(tenant_id, service)
        .map_err(|e| bad_request(format!("service '{}': {e}", service.name)))
}

/// `POST /v{version}/services/create` — create a service.
pub async fn create_service(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(spec): Json<models::ServiceSpec>,
) -> ApiResult<(StatusCode, Json<models::ServiceCreateResponse>)> {
    let tenant_id = tenant_scope(&caller)?;
    let mut svc = translate::service_spec_to_state(&spec).map_err(ApiError::BadRequest)?;
    svc.tenant_id = tenant_id.to_owned();
    Tenant::validate_object_name(tenant_id, &svc.name).map_err(bad_request)?;
    check_tenant_binds(&app, tenant_id, &svc)?;
    if find_service(&app, tenant_id, &svc.name).await?.is_some() {
        return Err(conflict("service ID already exists"));
    }
    svc.id = Tenant::object_id(tenant_id, &svc.name);
    resolve_service_references(&app, tenant_id, &mut svc).await?;

    ensure_placeable(&app, &svc, None).await?;

    app.store
        .upsert_service(svc.clone())
        .await
        .map_err(ApiError::from)?;

    tracing::info!(tenant = %tenant_id, service = %svc.id, image = %svc.image, "service created via API");

    Ok((
        StatusCode::CREATED,
        Json(models::ServiceCreateResponse {
            ID: svc.id,
            Warning: None,
        }),
    ))
}

/// `GET /v{version}/services/{id}` — inspect a service.
pub async fn get_service(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<Json<models::Service>> {
    let tenant_id = tenant_scope(&caller)?;
    let services = app.store.list_services().await?;
    let tasks = app.store.list_tasks().await?;
    let statuses = app.task_statuses().await?;
    let networks: Vec<_> = app
        .store
        .list_networks()
        .await?
        .into_iter()
        .filter(|network| network.tenant_id == tenant_id)
        .collect();

    let svc = services
        .iter()
        .find(|service| service.tenant_id == tenant_id && (service.id == id || service.name == id))
        .ok_or_else(|| not_found("service", &id))?;

    let mut docker_svc = translate::service_to_docker(svc);
    docker_svc.TaskList = tasks
        .iter()
        .filter(|task| task.tenant_id == tenant_id && task.service_id == svc.id)
        .map(|task| {
            let actual = task_status_for_api(&app, task, &statuses);
            translate::task_to_docker(task, actual.as_deref(), &networks)
        })
        .collect();

    Ok(Json(docker_svc))
}

/// `DELETE /v{version}/services/{id}` — remove a service.
pub async fn delete_service(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let tenant_id = tenant_scope(&caller)?;
    let services = app.store.list_services().await?;
    let svc = services
        .iter()
        .find(|service| service.tenant_id == tenant_id && (service.id == id || service.name == id))
        .ok_or_else(|| not_found("service", &id))?;

    let tasks = app.store.list_tasks().await?;
    for task in tasks
        .iter()
        .filter(|task| task.tenant_id == tenant_id && task.service_id == svc.id)
    {
        app.store
            .remove_task(task.id.clone(), &task.tenant_id)
            .await?;
    }

    app.store
        .remove_service(svc.id.clone(), &svc.tenant_id)
        .await?;

    tracing::info!(tenant = %tenant_id, service = %svc.id, "service removed via API");

    Ok(StatusCode::NO_CONTENT)
}

/// `POST /v{version}/services/{id}/update` — update a service.
pub async fn update_service(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
    Query(_query): Query<models::ServiceUpdateQuery>,
    Json(spec): Json<models::ServiceSpec>,
) -> ApiResult<Json<serde_json::Value>> {
    let tenant_id = tenant_scope(&caller)?;
    let services = app.store.list_services().await?;
    let existing = services
        .iter()
        .find(|service| service.tenant_id == tenant_id && (service.id == id || service.name == id))
        .ok_or_else(|| not_found("service", &id))?;

    let mut svc = translate::service_spec_to_state(&spec).map_err(ApiError::BadRequest)?;
    svc.tenant_id = tenant_id.to_owned();
    // A Docker client that drops the egress label must not drop the policy.
    if svc.egress.is_none() {
        svc.egress = existing.egress.clone();
        translate::sync_required_egress_label(&mut svc);
    }
    // A Docker client drops `HostIP`: keep the stored address of the same port
    // instead of widening it to every node address.
    let posted = spec
        .EndpointSpec
        .iter()
        .flat_map(|endpoint| &endpoint.Ports)
        .filter(|port| port.TargetPort.is_some());
    for (port, _) in svc
        .ports
        .iter_mut()
        .zip(posted)
        .filter(|(_, posted)| posted.HostIP.is_none())
    {
        port.host_ip = existing
            .ports
            .iter()
            .find(|stored| {
                (
                    stored.published,
                    &stored.protocol,
                    stored.target,
                    stored.mode,
                ) == (port.published, &port.protocol, port.target, port.mode)
            })
            .and_then(|stored| stored.host_ip);
    }
    svc.check_agent_egress()
        .map_err(|e| bad_request(format!("service '{id}': {e}")))?;
    check_tenant_binds(&app, tenant_id, &svc)?;
    resolve_service_references(&app, tenant_id, &mut svc).await?;
    svc.id = existing.id.clone();
    svc.name = existing.name.clone();

    let comparable = |s: &minga_state::types::Service| minga_state::types::Service {
        previous: None,
        stop_grace_period_secs: None,
        stop_signal: None,
        update: Default::default(),
        rollback: None,
        ..s.clone()
    };
    svc.previous = if comparable(&svc) == comparable(existing) {
        existing.previous.clone()
    } else {
        Some(Box::new(minga_state::types::Service {
            previous: None,
            stop_grace_period_secs: None,
            stop_signal: None,
            ..existing.clone()
        }))
    };
    // A spec this update would refuse cannot become its rollback target.
    if svc.previous.as_deref().is_some_and(|previous| {
        previous.check_agent_egress().is_err()
            || check_tenant_binds(&app, tenant_id, previous).is_err()
    }) {
        svc.previous = None;
    }

    ensure_placeable(&app, &svc, Some(&svc.id)).await?;

    app.store
        .upsert_service(svc.clone())
        .await
        .map_err(ApiError::from)?;

    tracing::info!(tenant = %tenant_id, service = %svc.id, "service updated via API");

    Ok(ok_message(""))
}

// ---------------------------------------------------------------------------
// Tasks
// ---------------------------------------------------------------------------

/// `GET /v{version}/tasks` — list tasks.
pub async fn list_tasks(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<models::TaskListQuery>,
) -> ApiResult<Json<Vec<models::Task>>> {
    let filters = models::parse_filters(query.filters.as_deref());
    let label_filters = label_filters(&filters);
    let service_filters = filters.get("service").cloned().unwrap_or_default();
    let node_filters = filters.get("node").cloned().unwrap_or_default();
    let desired_state_filters = filters.get("desired-state").cloned().unwrap_or_default();

    let tenant_id = tenant_scope(&caller)?;
    let mut tasks: Vec<_> = app
        .store
        .list_tasks()
        .await?
        .into_iter()
        .filter(|task| task.tenant_id == tenant_id)
        .collect();
    let services: Vec<_> = app
        .store
        .list_services()
        .await?
        .into_iter()
        .filter(|service| service.tenant_id == tenant_id)
        .collect();

    tasks.retain(|task| services.iter().any(|service| service.id == task.service_id));
    let statuses = app.task_statuses().await?;
    let networks: Vec<_> = app
        .store
        .list_networks()
        .await?
        .into_iter()
        .filter(|network| network.tenant_id == tenant_id)
        .collect();
    let result: Vec<models::Task> = tasks
        .iter()
        .filter(|t| {
            // Service filter.
            if !service_filters.is_empty()
                && !service_filters.iter().any(|f| {
                    f == &t.service_id
                        || services
                            .iter()
                            .find(|s| s.id == t.service_id)
                            .map(|s| &s.name == f)
                            .unwrap_or(false)
                })
            {
                return false;
            }
            // Node filter.
            if !node_filters.is_empty() && !node_filters.iter().any(|f| f == &t.node_id.to_string())
            {
                return false;
            }
            // Desired-state filter.
            if !desired_state_filters.is_empty() {
                let desired = match t.state {
                    minga_state::types::TaskState::Stopping
                    | minga_state::types::TaskState::Stopped
                    | minga_state::types::TaskState::Failed => "shutdown",
                    _ => "running",
                };
                if !desired_state_filters.iter().any(|f| f == desired) {
                    return false;
                }
            }
            // Label filter (stack namespace).
            if !label_filters.is_empty() {
                if let Some(svc) = services.iter().find(|s| s.id == t.service_id) {
                    let mut pseudo_labels = std::collections::HashMap::new();
                    if let Some(stack) = svc.env.get("MINGA_STACK") {
                        pseudo_labels
                            .insert("com.docker.stack.namespace".to_string(), stack.clone());
                    }
                    if !models::labels_match(&pseudo_labels, &label_filters) {
                        return false;
                    }
                }
            }
            true
        })
        .map(|task| {
            let actual = task_status_for_api(&app, task, &statuses);
            translate::task_to_docker(task, actual.as_deref(), &networks)
        })
        .collect();

    Ok(Json(result))
}

#[derive(Debug, Deserialize)]
pub struct TaskLogsQuery {
    tail: Option<usize>,
}

/// `GET /v{version}/tasks/{id}/logs` — read retained logs in the caller's tenant.
pub async fn task_logs(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, task_id)): Path<(String, String)>,
    Query(query): Query<TaskLogsQuery>,
) -> ApiResult<Json<Vec<minga_bus::LogEntry>>> {
    let tenant_id = tenant_scope(&caller)?;
    let task = app
        .store
        .get_task(&task_id)
        .await?
        .filter(|task| task.tenant_id == tenant_id)
        .ok_or_else(|| not_found("task", &task_id))?;
    if !app
        .store
        .get_service(&task.service_id)
        .await?
        .is_some_and(|service| service.tenant_id == tenant_id)
    {
        return Err(not_found("task", &task_id));
    }
    let bus = app
        .bus
        .as_ref()
        .ok_or_else(|| ApiError::Unavailable("task log service is not configured".into()))?;
    let tail = query.tail.unwrap_or(100).clamp(1, 200);
    let entries = bus
        .tenant_log_history(tenant_id, &task_id, tail)
        .await
        .map_err(|_| ApiError::Unavailable("task log query failed".into()))?;
    Ok(Json(entries))
}

/// `GET /v{version}/tasks/{id}` — inspect a task.
pub async fn get_task(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<Json<models::Task>> {
    let tenant_id = tenant_scope(&caller)?;
    let task = app
        .store
        .get_task(&id)
        .await?
        .filter(|task| task.tenant_id == tenant_id)
        .ok_or_else(|| not_found("task", &id))?;
    if !app
        .store
        .get_service(&task.service_id)
        .await?
        .is_some_and(|service| service.tenant_id == tenant_id)
    {
        return Err(not_found("task", &id));
    }
    let statuses = app.task_statuses().await?;
    let networks: Vec<_> = app
        .store
        .list_networks()
        .await?
        .into_iter()
        .filter(|network| network.tenant_id == tenant_id)
        .collect();

    let actual = task_status_for_api(&app, &task, &statuses);

    Ok(Json(translate::task_to_docker(
        &task,
        actual.as_deref(),
        &networks,
    )))
}

// ---------------------------------------------------------------------------
// Networks
// ---------------------------------------------------------------------------

/// `GET /v{version}/networks` — list networks.
pub async fn list_networks(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<models::NetworkListQuery>,
) -> ApiResult<Json<Vec<models::NetworkResource>>> {
    let filters = models::parse_filters(query.filters.as_deref());
    let name_filters = filters.get("name").cloned().unwrap_or_default();
    let id_filters = filters.get("id").cloned().unwrap_or_default();
    let label_filters = label_filters(&filters);

    let tenant_id = tenant_scope(&caller)?;
    let networks: Vec<_> = app
        .store
        .list_networks()
        .await?
        .into_iter()
        .filter(|network| network.tenant_id == tenant_id)
        .collect();
    let result: Vec<models::NetworkResource> = networks
        .iter()
        .filter(|n| name_matches(&n.name, &name_filters))
        .filter(|n| id_filters.is_empty() || id_filters.iter().any(|f| f == &n.id))
        .filter(|n| models::labels_match(&n.labels, &label_filters))
        .map(translate::network_to_docker)
        .collect();

    Ok(Json(result))
}

/// `POST /v{version}/networks/create` — create a network.
pub async fn create_network(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(req): Json<models::NetworkCreateRequest>,
) -> ApiResult<(StatusCode, Json<models::NetworkCreateResponse>)> {
    let tenant_id = tenant_scope(&caller)?;
    // Before the existing-network shortcut: that one must not answer as if it
    // were isolated.
    if req.Internal == Some(true) {
        return Err(bad_request(
            "`Internal` networks are not supported yet: Minga does not block external egress",
        ));
    }
    if let Some(network) = find_network(&app, tenant_id, &req.Name).await? {
        return Ok((
            StatusCode::CREATED,
            Json(models::NetworkCreateResponse {
                ID: network.id,
                Warning: None,
            }),
        ));
    }
    Tenant::validate_object_name(tenant_id, &req.Name).map_err(bad_request)?;

    minga_net::overlay::check_driver_opts(&req.Name, req.Options.keys().map(String::as_str))
        .map_err(bad_request)?;
    let mut net = translate::network_create_to_state(&req);
    net.tenant_id = tenant_id.to_owned();
    net.id = Tenant::object_id(tenant_id, &req.Name);
    // An explicit subnet must stay inside the overlay and not overlap another
    // network's. Networks without one get theirs from the leader's next
    // reconcile pass.
    if let Some(raw) = &net.subnet {
        let subnet = minga_net::Cidr::parse(raw).map_err(|e| bad_request(e.to_string()))?;
        let supernet = app.store.overlay_supernet().unwrap_or_else(|| {
            minga_net::Cidr::parse(minga_net::DEFAULT_SUPERNET).expect("default supernet parses")
        });
        minga_net::overlay::check_network_subnet(&subnet, Some(&supernet)).map_err(bad_request)?;
        for other in app.store.list_networks().await? {
            let Some(theirs) = other.subnet.as_deref() else {
                continue;
            };
            if minga_net::Cidr::parse(theirs).is_ok_and(|t| t.overlaps(&subnet)) {
                return Err(conflict(
                    "network subnet overlaps an existing cluster network",
                ));
            }
        }
    }
    app.store.upsert_network(net.clone()).await?;

    tracing::info!(tenant = %tenant_id, network = %net.id, driver = %net.driver, "network created via API");

    Ok((
        StatusCode::CREATED,
        Json(models::NetworkCreateResponse {
            ID: net.id,
            Warning: None,
        }),
    ))
}

/// `GET /v{version}/networks/{id}` — inspect a network.
pub async fn get_network(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<Json<models::NetworkResource>> {
    let tenant_id = tenant_scope(&caller)?;
    let net = find_network(&app, tenant_id, &id)
        .await?
        .ok_or_else(|| not_found("network", &id))?;

    Ok(Json(translate::network_to_docker(&net)))
}

/// `DELETE /v{version}/networks/{id}` — remove a network.
pub async fn delete_network(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let tenant_id = tenant_scope(&caller)?;
    let net = find_network(&app, tenant_id, &id)
        .await?
        .ok_or_else(|| not_found("network", &id))?;

    app.store
        .remove_network(net.id.clone(), &net.tenant_id)
        .await?;

    tracing::info!(tenant = %tenant_id, network = %net.id, "network removed via API");

    Ok(StatusCode::NO_CONTENT)
}

// ---------------------------------------------------------------------------
// Secrets
// ---------------------------------------------------------------------------

/// `GET /v{version}/secrets` — list secrets.
pub async fn list_secrets(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<models::SecretListQuery>,
) -> ApiResult<Json<Vec<models::Secret>>> {
    let tenant_id = tenant_scope(&caller)?;
    let filters = models::parse_filters(query.filters.as_deref());
    let name_filters = filters.get("name").cloned().unwrap_or_default();
    let id_filters = filters.get("id").cloned().unwrap_or_default();
    let label_filters = label_filters(&filters);

    let secrets: Vec<_> = app
        .store
        .list_secrets()
        .await?
        .into_iter()
        .filter(|secret| secret.tenant_id == tenant_id)
        .collect();
    let result: Vec<models::Secret> = secrets
        .iter()
        .filter(|s| name_matches(&s.name, &name_filters))
        .filter(|s| id_filters.is_empty() || id_filters.iter().any(|f| f == &s.id))
        .filter(|s| models::labels_match(&s.labels, &label_filters))
        .map(translate::secret_to_docker)
        .collect();

    Ok(Json(result))
}

/// `POST /v{version}/secrets/create` — create a secret.
///
/// Only **metadata** is accepted. Docker's API allows an inline `Data`
/// payload, but Minga has no secure path for a value submitted over the
/// wire: it would have to travel through the API, into Raft, and out to
/// every node. Accepting the field and silently dropping it would report
/// success for a secret that does not exist, so a non-empty `Data` is
/// refused with a clear error instead.
pub async fn create_secret(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(spec): Json<models::SecretSpec>,
) -> ApiResult<(StatusCode, Json<models::SecretCreateResponse>)> {
    let tenant_id = tenant_scope(&caller)?;
    if !spec.Data.is_empty() {
        return Err(bad_request(
            "creating a secret with inline data is not supported: \
             Minga secrets carry metadata only, and the value must be \
             provisioned on the node's secret store",
        ));
    }

    if find_secret(&app, tenant_id, &spec.Name).await?.is_some() {
        return Err(conflict("secret ID already exists"));
    }
    Tenant::validate_object_name(tenant_id, &spec.Name).map_err(bad_request)?;

    let mut secret = translate::secret_spec_to_state(&spec);
    secret.tenant_id = tenant_id.to_owned();
    secret.id = Tenant::object_id(tenant_id, &spec.Name);
    app.store.upsert_secret(secret.clone()).await?;

    tracing::info!(tenant = %tenant_id, secret = %secret.id, "secret created via API");

    Ok((
        StatusCode::CREATED,
        Json(models::SecretCreateResponse { ID: secret.id }),
    ))
}

/// `GET /v{version}/secrets/{id}` — inspect a secret.
pub async fn get_secret(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<Json<models::Secret>> {
    let tenant_id = tenant_scope(&caller)?;
    let secret = find_secret(&app, tenant_id, &id)
        .await?
        .ok_or_else(|| not_found("secret", &id))?;

    Ok(Json(translate::secret_to_docker(&secret)))
}

/// `DELETE /v{version}/secrets/{id}` — remove a secret.
pub async fn delete_secret(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let tenant_id = tenant_scope(&caller)?;
    let secret = find_secret(&app, tenant_id, &id)
        .await?
        .ok_or_else(|| not_found("secret", &id))?;

    app.store
        .remove_secret(secret.id.clone(), &secret.tenant_id)
        .await?;

    tracing::info!(tenant = %tenant_id, secret = %secret.id, "secret removed via API");

    Ok(StatusCode::NO_CONTENT)
}

// ---------------------------------------------------------------------------
// Configs
// ---------------------------------------------------------------------------

/// `GET /v{version}/configs` — list configs.
pub async fn list_configs(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Query(query): Query<models::ConfigListQuery>,
) -> ApiResult<Json<Vec<models::Config>>> {
    let tenant_id = tenant_scope(&caller)?;
    let filters = models::parse_filters(query.filters.as_deref());
    let name_filters = filters.get("name").cloned().unwrap_or_default();
    let id_filters = filters.get("id").cloned().unwrap_or_default();
    let label_filters = label_filters(&filters);

    let configs: Vec<_> = app
        .store
        .list_configs()
        .await?
        .into_iter()
        .filter(|config| config.tenant_id == tenant_id)
        .collect();
    let result: Vec<models::Config> = configs
        .iter()
        .filter(|c| name_matches(&c.name, &name_filters))
        .filter(|c| id_filters.is_empty() || id_filters.iter().any(|f| f == &c.id))
        .filter(|c| models::labels_match(&c.labels, &label_filters))
        .map(translate::config_to_docker)
        .collect();

    Ok(Json(result))
}

/// `POST /v{version}/configs/create` — create a config.
pub async fn create_config(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Json(spec): Json<models::ConfigSpec>,
) -> ApiResult<(StatusCode, Json<models::ConfigCreateResponse>)> {
    let tenant_id = tenant_scope(&caller)?;
    if find_config(&app, tenant_id, &spec.Name).await?.is_some() {
        return Err(conflict("config ID already exists"));
    }
    Tenant::validate_object_name(tenant_id, &spec.Name).map_err(bad_request)?;

    let mut config = translate::config_spec_to_state(&spec);
    config.tenant_id = tenant_id.to_owned();
    config.id = Tenant::object_id(tenant_id, &spec.Name);
    app.store.upsert_config(config.clone()).await?;

    tracing::info!(tenant = %tenant_id, config = %config.id, "config created via API");

    Ok((
        StatusCode::CREATED,
        Json(models::ConfigCreateResponse { ID: config.id }),
    ))
}

/// `GET /v{version}/configs/{id}` — inspect a config.
pub async fn get_config(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<Json<models::Config>> {
    let tenant_id = tenant_scope(&caller)?;
    let config = find_config(&app, tenant_id, &id)
        .await?
        .ok_or_else(|| not_found("config", &id))?;

    Ok(Json(translate::config_to_docker(&config)))
}

/// `DELETE /v{version}/configs/{id}` — remove a config.
pub async fn delete_config(
    State(app): State<Arc<AppState>>,
    Extension(caller): Extension<Caller>,
    Path((_version, id)): Path<(String, String)>,
) -> ApiResult<StatusCode> {
    let tenant_id = tenant_scope(&caller)?;
    let config = find_config(&app, tenant_id, &id)
        .await?
        .ok_or_else(|| not_found("config", &id))?;

    app.store
        .remove_config(config.id.clone(), &config.tenant_id)
        .await?;

    tracing::info!(tenant = %tenant_id, config = %config.id, "config removed via API");

    Ok(StatusCode::NO_CONTENT)
}

// ---------------------------------------------------------------------------
// Fallback
// ---------------------------------------------------------------------------

/// Fallback handler for unimplemented endpoints.
pub async fn fallback() -> ApiResult<StatusCode> {
    Err(ApiError::NotFound(
        "endpoint not implemented by Minga".to_string(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse;
    use minga_bus::MemoryBus;
    use minga_state::types::{NodeStatus, Task, TaskSpec, TaskState};
    use std::collections::{BTreeMap, HashMap};

    /// An AppState with a single active node of `cpus` CPUs.
    async fn app_with_node(cpus: f64) -> (Arc<AppState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            StateStore::open(1, "127.0.0.1:0", dir.path(), BTreeMap::new())
                .await
                .unwrap(),
        );
        store
            .upsert_node(ClusterNode {
                id: 1,
                address: "127.0.0.1:50051".to_string(),
                labels: HashMap::new(),
                status: NodeStatus::Active,
                capacity: ResourceSpec {
                    cpus,
                    memory_bytes: 0,
                    gpus: 0,
                },
                wg_public_key: None,
                wg_endpoint: None,
                overlay_ip: None,
                tenant_id: minga_state::types::DEFAULT_TENANT_ID.to_owned(),
                last_seen_unix: None,
                role: Default::default(),
                reserved_ports: Vec::new(),
                nats_user_public_key: None,
            })
            .await
            .unwrap();
        (Arc::new(AppState::with_bus(store, MemoryBus::new())), dir)
    }

    fn caller_in(tenant: &str) -> Extension<Caller> {
        Extension(Caller {
            name: "test".into(),
            role: crate::auth::ApiRole::Admin,
            tenant_id: Some(tenant.into()),
            cluster_operator: false,
        })
    }

    async fn add_tenant(app: &Arc<AppState>, id: &str) {
        app.store
            .create_tenant(Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: id.into(),
                name: id.into(),
                quotas: Default::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();
    }

    fn body<T: serde::de::DeserializeOwned>(value: serde_json::Value) -> Json<T> {
        Json(serde_json::from_value(value).unwrap())
    }

    /// A service with no replicas, so it needs no node, that names a network and a secret.
    fn named_service(name: &str, network: &str, secret: &str) -> serde_json::Value {
        serde_json::json!({
            "Name": name,
            "TaskTemplate": {
                "ContainerSpec": {
                    "Image": "nginx:latest",
                    "Secrets": [{
                        "SecretID": secret,
                        "SecretName": secret,
                        "File": {"Name": secret, "UID": "0", "GID": "0", "Mode": 0}
                    }]
                },
                "Networks": [{"Target": network}]
            },
            "Mode": {"Replicated": {"Replicas": 0}}
        })
    }

    fn version_path(id: &str) -> Path<(String, String)> {
        Path(("v1.41".to_string(), id.to_string()))
    }

    // Each service is judged under its own tenant, whoever imports it.
    #[tokio::test]
    async fn a_state_import_carrying_a_refused_bind_writes_nothing() {
        let (app, _dir) = app_with_node(1.0).await;
        add_tenant(&app, "acme").await;
        let service = serde_json::json!({
            "Name": "web",
            "TaskTemplate": {"ContainerSpec": {"Image": "nginx:latest"}},
        });
        let mut service =
            translate::service_spec_to_state(&serde_json::from_value(service).unwrap()).unwrap();
        service.id = "acme.web".into();
        service.tenant_id = "acme".into();
        let mut refused = service.clone();
        refused.mounts = vec![minga_state::types::ServiceMount {
            kind: minga_state::types::MountKind::Bind,
            source: "/var/lib/minga/secrets".into(),
            target: "/s".into(),
            read_only: true,
        }];
        let mut with_previous = service.clone();
        with_previous.previous = Some(Box::new(refused.clone()));
        // A rollback revision cannot name `default` to escape the rule.
        let mut forged = with_previous.clone();
        forged.previous.as_mut().unwrap().tenant_id = "default".into();
        let import = |service: &minga_state::types::Service| {
            import_state(
                State(app.clone()),
                caller_in("acme"),
                Query(ImportQuery { overwrite: false }),
                body(serde_json::json!({
                    "format_version": minga_state::codec::FORMAT_VERSION,
                    "exported_at_unix": 1,
                    "tenants": [],
                    "services": [service],
                    "networks": [],
                    "volumes": [],
                    "secrets": [],
                    "configs": [],
                })),
            )
        };
        for carried in [&refused, &with_previous, &forged] {
            let error = import(carried).await.unwrap_err();
            assert!(
                matches!(&error, ApiError::BadRequest(m) if m.contains("`/var/lib/minga/secrets` is refused")),
                "{error:?}"
            );
        }
        assert!(app.store.list_services().await.unwrap().is_empty());
        assert!(import(&service).await.is_ok());
    }

    #[tokio::test]
    async fn two_tenants_can_each_create_the_same_names() {
        let (app, _dir) = app_with_node(1.0).await;
        for tenant in ["acme", "beta"] {
            add_tenant(&app, tenant).await;
        }
        let mut created = Vec::new();
        for tenant in ["default", "acme", "beta"] {
            let (_, Json(network)) = create_network(
                State(app.clone()),
                caller_in(tenant),
                net_req("shared", serde_json::json!({})),
            )
            .await
            .unwrap();
            let (_, Json(secret)) = create_secret(
                State(app.clone()),
                caller_in(tenant),
                body(serde_json::json!({"Name": "db"})),
            )
            .await
            .unwrap();
            let (_, Json(config)) = create_config(
                State(app.clone()),
                caller_in(tenant),
                body(serde_json::json!({"Name": "cfg", "Data": "eA=="})),
            )
            .await
            .unwrap();
            let (_, Json(service)) = create_service(
                State(app.clone()),
                caller_in(tenant),
                body(named_service("web", "shared", "db")),
            )
            .await
            .unwrap();
            // The service holds the IDs of this tenant's own network and secret.
            let stored = app.store.get_service(&service.ID).await.unwrap().unwrap();
            assert_eq!(stored.tenant_id, tenant);
            assert_eq!(stored.networks, std::slice::from_ref(&network.ID));
            assert_eq!(stored.secrets[0].secret_id, secret.ID);
            created.push((network.ID, secret.ID, config.ID, service.ID));
        }
        let ids = |prefix: &str| {
            ["shared", "db", "cfg", "web"].map(|name| {
                if prefix.is_empty() {
                    name.to_string()
                } else {
                    format!("{prefix}.{name}")
                }
            })
        };
        // The default tenant keeps bare IDs; the others are qualified, so they differ.
        for (got, prefix) in created.iter().zip(["", "acme", "beta"]) {
            assert_eq!([&got.0, &got.1, &got.2, &got.3], ids(prefix).each_ref());
        }

        // Each tenant reads and removes its own by name, and no other.
        let Json(secret) = get_secret(State(app.clone()), caller_in("acme"), version_path("db"))
            .await
            .unwrap();
        assert_eq!(secret.ID, "acme.db");
        delete_config(State(app.clone()), caller_in("acme"), version_path("cfg"))
            .await
            .unwrap();
        assert!(app.store.get_config("acme.cfg").await.unwrap().is_none());
        assert!(app.store.get_config("beta.cfg").await.unwrap().is_some());
        assert!(app.store.get_config("cfg").await.unwrap().is_some());
        // Creating a name the tenant already has is still a conflict.
        let error = create_secret(
            State(app.clone()),
            caller_in("acme"),
            body(serde_json::json!({"Name": "db"})),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
    }

    #[tokio::test]
    async fn another_tenants_name_is_the_same_as_no_name() {
        let (app, _dir) = app_with_node(1.0).await;
        for tenant in ["acme", "beta"] {
            add_tenant(&app, tenant).await;
        }
        let _ = create_secret(
            State(app.clone()),
            caller_in("acme"),
            body(serde_json::json!({"Name": "only-acme"})),
        )
        .await
        .unwrap();
        // Beta reads it and refers to it exactly as it would an absent name.
        let foreign = get_secret(
            State(app.clone()),
            caller_in("beta"),
            version_path("only-acme"),
        )
        .await
        .unwrap_err();
        let absent = get_secret(
            State(app.clone()),
            caller_in("beta"),
            version_path("nobody"),
        )
        .await
        .unwrap_err();
        assert!(matches!(foreign, ApiError::NotFound(_)), "{foreign:?}");
        assert!(matches!(absent, ApiError::NotFound(_)), "{absent:?}");
        let network = create_network(
            State(app.clone()),
            caller_in("beta"),
            net_req("n", serde_json::json!({})),
        )
        .await
        .unwrap();
        let refers = |secret: &str| body::<models::ServiceSpec>(named_service("svc", "n", secret));
        let foreign = create_service(State(app.clone()), caller_in("beta"), refers("only-acme"))
            .await
            .unwrap_err();
        let absent = create_service(State(app.clone()), caller_in("beta"), refers("nobody"))
            .await
            .unwrap_err();
        let (ApiError::BadRequest(foreign), ApiError::BadRequest(absent)) = (foreign, absent)
        else {
            panic!("a foreign and an absent secret must both be refused as not declared");
        };
        assert_eq!(
            foreign.replace("only-acme", "X"),
            absent.replace("nobody", "X")
        );
        drop(network);
        // And beta can create a name acme holds, as it could an absent one.
        let (status, Json(created)) = create_secret(
            State(app.clone()),
            caller_in("beta"),
            body(serde_json::json!({"Name": "only-acme"})),
        )
        .await
        .unwrap();
        assert_eq!(
            (status, created.ID.as_str()),
            (StatusCode::CREATED, "beta.only-acme")
        );
    }

    /// `docker stack deploy` lists the stack's services by label and keys them
    /// by `Spec.Name`: it updates the ones it finds and creates the rest (#290).
    #[tokio::test]
    async fn a_service_is_reported_under_the_name_its_tenant_gave_it() {
        let (app, _dir) = app_with_node(1.0).await;
        for tenant in ["acme", "beta"] {
            add_tenant(&app, tenant).await;
        }
        let spec = |name: &str, image: &str| {
            body::<models::ServiceSpec>(serde_json::json!({
                "Name": name,
                "Labels": {"com.docker.stack.namespace": "shop"},
                "TaskTemplate": {"ContainerSpec": {"Image": image}},
                "Mode": {"Replicated": {"Replicas": 0}}
            }))
        };
        for tenant in ["acme", "beta"] {
            let _ = create_service(
                State(app.clone()),
                caller_in(tenant),
                spec("shop_web", "a:1"),
            )
            .await
            .unwrap();
        }
        let listed = |tenant: &'static str| {
            let app = app.clone();
            async move {
                let query = serde_json::from_value(serde_json::json!({
                    "filters": r#"{"label":["com.docker.stack.namespace=shop"]}"#
                }))
                .unwrap();
                let Json(services) = list_services(State(app), caller_in(tenant), Query(query))
                    .await
                    .unwrap();
                services
                    .into_iter()
                    .map(|service| (service.ID, service.Spec.Name.unwrap()))
                    .collect::<Vec<_>>()
            }
        };
        for tenant in ["acme", "beta"] {
            let id = format!("{tenant}.shop_web");
            let own = [(id.clone(), "shop_web".to_string())];
            assert_eq!(listed(tenant).await, own);
            for given in ["shop_web", id.as_str()] {
                let Json(service) =
                    get_service(State(app.clone()), caller_in(tenant), version_path(given))
                        .await
                        .unwrap();
                assert_eq!(service.ID, id);
                assert_eq!(service.Spec.Name.as_deref(), Some("shop_web"));
            }
        }
        let foreign = get_service(
            State(app.clone()),
            caller_in("beta"),
            version_path("acme.shop_web"),
        )
        .await
        .unwrap_err();
        assert!(matches!(foreign, ApiError::NotFound(_)), "{foreign:?}");

        // The redeploy: the CLI found the name, so it posts an update to its ID.
        let _ = update_service(
            State(app.clone()),
            caller_in("acme"),
            version_path("acme.shop_web"),
            Query(serde_json::from_value(serde_json::json!({"version": 1})).unwrap()),
            spec("shop_web", "a:2"),
        )
        .await
        .unwrap();
        let stored = app.store.list_services().await.unwrap();
        let mut stored: Vec<_> = stored
            .iter()
            .map(|s| (s.id.as_str(), s.name.as_str(), s.image.as_str()))
            .collect();
        stored.sort_unstable();
        assert_eq!(
            stored,
            [
                ("acme.shop_web", "shop_web", "a:2"),
                ("beta.shop_web", "shop_web", "a:1"),
            ]
        );

        // The default tenant's IDs are not qualified, so nothing is removed,
        // even from one that looks qualified.
        for (id, name) in [("shop.web", "web"), ("default.web", "default.web")] {
            let mut legacy = translate::service_spec_to_state(&spec(id, "a:1")).unwrap();
            legacy.name = name.to_string();
            app.store.upsert_service(legacy).await.unwrap();
            let Json(service) =
                get_service(State(app.clone()), caller_in("default"), version_path(id))
                    .await
                    .unwrap();
            assert_eq!(service.Spec.Name.as_deref(), Some(id));
        }
    }

    /// The IDs each list `docker stack rm <stack>` makes returns, sorted:
    /// services, secrets, configs, networks.
    async fn stack_objects(app: &Arc<AppState>, tenant: &str, stack: &str) -> [Vec<String>; 4] {
        let query = || {
            serde_json::json!({
                "filters": format!(r#"{{"label":{{"com.docker.stack.namespace={stack}":true}}}}"#)
            })
        };
        let app = || State(app.clone());
        let Json(services) = list_services(
            app(),
            caller_in(tenant),
            Query(serde_json::from_value(query()).unwrap()),
        )
        .await
        .unwrap();
        let Json(secrets) = list_secrets(
            app(),
            caller_in(tenant),
            Query(serde_json::from_value(query()).unwrap()),
        )
        .await
        .unwrap();
        let Json(configs) = list_configs(
            app(),
            caller_in(tenant),
            Query(serde_json::from_value(query()).unwrap()),
        )
        .await
        .unwrap();
        let Json(networks) = list_networks(
            app(),
            caller_in(tenant),
            Query(serde_json::from_value(query()).unwrap()),
        )
        .await
        .unwrap();
        let mut ids: [Vec<String>; 4] = [
            services.into_iter().map(|s| s.ID).collect(),
            secrets.into_iter().map(|s| s.ID).collect(),
            configs.into_iter().map(|c| c.ID).collect(),
            networks.into_iter().map(|n| n.ID).collect(),
        ];
        for list in &mut ids {
            list.sort();
        }
        ids
    }

    /// One object of each kind, labelled as `docker stack deploy` labels them.
    async fn deploy_labelled_stack(app: &Arc<AppState>, tenant: &str, stack: &str) {
        let labels = serde_json::json!({"com.docker.stack.namespace": stack});
        let name = |kind: &str| format!("{stack}_{kind}");
        let _ = create_network(
            State(app.clone()),
            caller_in(tenant),
            net_req(&name("net"), serde_json::json!({"Labels": labels})),
        )
        .await
        .unwrap();
        let _ = create_secret(
            State(app.clone()),
            caller_in(tenant),
            body(serde_json::json!({"Name": name("key"), "Labels": labels})),
        )
        .await
        .unwrap();
        let _ = create_config(
            State(app.clone()),
            caller_in(tenant),
            body(serde_json::json!({"Name": name("conf"), "Labels": labels, "Data": ""})),
        )
        .await
        .unwrap();
        let mut service = named_service(&name("web"), &name("net"), &name("key"));
        service["Labels"] = labels;
        let _ = create_service(State(app.clone()), caller_in(tenant), body(service))
            .await
            .unwrap();
    }

    /// #289: `docker stack rm` removes whatever its label filters return, so a
    /// list that ignores them deletes the whole tenant's objects.
    #[tokio::test]
    async fn docker_stack_rm_removes_the_named_stack_and_nothing_else() {
        let (app, _dir) = app_with_node(1.0).await;
        for tenant in ["acme", "beta"] {
            add_tenant(&app, tenant).await;
            for stack in ["shop", "blog"] {
                deploy_labelled_stack(&app, tenant, stack).await;
            }
        }
        // Declared by hand: no stack owns it.
        let _ = create_secret(
            State(app.clone()),
            caller_in("acme"),
            body(serde_json::json!({"Name": "shared"})),
        )
        .await
        .unwrap();
        let ids = |tenant: &str, stack: &str| {
            ["web", "key", "conf", "net"].map(|kind| vec![format!("{tenant}.{stack}_{kind}")])
        };
        for tenant in ["acme", "beta"] {
            for stack in ["shop", "blog"] {
                assert_eq!(
                    stack_objects(&app, tenant, stack).await,
                    ids(tenant, stack),
                    "{tenant}/{stack}"
                );
            }
        }
        let Json(secret) = get_secret(
            State(app.clone()),
            caller_in("acme"),
            version_path("shop_key"),
        )
        .await
        .unwrap();
        assert_eq!(secret.Spec.Labels["com.docker.stack.namespace"], "shop");
        let Json(config) = get_config(
            State(app.clone()),
            caller_in("acme"),
            version_path("shop_conf"),
        )
        .await
        .unwrap();
        assert_eq!(config.Spec.Labels["com.docker.stack.namespace"], "shop");
        let Json(network) = get_network(
            State(app.clone()),
            caller_in("acme"),
            version_path("shop_net"),
        )
        .await
        .unwrap();
        assert_eq!(network.Labels["com.docker.stack.namespace"], "shop");

        // The CLI's order: services, secrets, configs, networks.
        let [services, secrets, configs, networks] = stack_objects(&app, "acme", "shop").await;
        let app_state = || State(app.clone());
        for id in &services {
            delete_service(app_state(), caller_in("acme"), version_path(id))
                .await
                .unwrap();
        }
        for id in &secrets {
            delete_secret(app_state(), caller_in("acme"), version_path(id))
                .await
                .unwrap();
        }
        for id in &configs {
            delete_config(app_state(), caller_in("acme"), version_path(id))
                .await
                .unwrap();
        }
        for id in &networks {
            delete_network(app_state(), caller_in("acme"), version_path(id))
                .await
                .unwrap();
        }

        assert_eq!(
            stack_objects(&app, "acme", "shop").await,
            <[Vec<String>; 4]>::default()
        );
        for (tenant, stack) in [("acme", "blog"), ("beta", "shop"), ("beta", "blog")] {
            assert_eq!(
                stack_objects(&app, tenant, stack).await,
                ids(tenant, stack),
                "{tenant}/{stack}"
            );
        }
        assert!(app.store.get_secret("acme.shared").await.unwrap().is_some());
    }

    #[tokio::test]
    async fn a_secret_a_service_or_its_rollback_names_is_not_removed() {
        let (app, _dir) = app_with_node(1.0).await;
        for tenant in ["acme", "beta"] {
            add_tenant(&app, tenant).await;
        }
        for name in ["mounted", "earlier", "routed"] {
            let _ = create_secret(
                State(app.clone()),
                caller_in("acme"),
                body(serde_json::json!({"Name": name})),
            )
            .await
            .unwrap();
        }
        let _ = create_network(
            State(app.clone()),
            caller_in("acme"),
            net_req("n", serde_json::json!({})),
        )
        .await
        .unwrap();
        let _ = create_service(
            State(app.clone()),
            caller_in("acme"),
            body(named_service("web", "n", "mounted")),
        )
        .await
        .unwrap();
        let mut service = app.store.get_service("acme.web").await.unwrap().unwrap();
        let mut previous = service.clone();
        previous.secrets = vec![minga_state::types::SecretRef::new(
            "acme.earlier",
            "/run/secrets/earlier",
        )];
        service.previous = Some(Box::new(previous));
        service.egress = Some(egress_policy("acme.routed"));
        app.store.upsert_service(service).await.unwrap();

        for name in ["mounted", "earlier", "routed"] {
            let delete = |tenant: &'static str, given: String| {
                delete_secret(State(app.clone()), caller_in(tenant), version_path(&given))
            };
            // Another tenant learns nothing, in use or not (ADR 0008 §2).
            for given in [name.to_string(), format!("acme.{name}")] {
                let error = delete("beta", given).await.unwrap_err();
                assert!(matches!(error, ApiError::NotFound(_)), "{error:?}");
            }
            let error = delete("acme", name.to_string()).await.unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("secret acme.{name} is in use by service acme.web")
            );
            assert_eq!(error.into_response().status(), StatusCode::CONFLICT);
            assert!(app
                .store
                .get_secret(format!("acme.{name}"))
                .await
                .unwrap()
                .is_some());
        }

        delete_service(State(app.clone()), caller_in("acme"), version_path("web"))
            .await
            .unwrap();
        for name in ["mounted", "earlier", "routed"] {
            let status = delete_secret(State(app.clone()), caller_in("acme"), version_path(name))
                .await
                .unwrap();
            assert_eq!(status, StatusCode::NO_CONTENT, "{name}");
        }
    }

    #[tokio::test]
    async fn objects_stored_with_a_bare_id_are_still_found_by_name_by_their_tenant_only() {
        let (app, _dir) = app_with_node(1.0).await;
        for tenant in ["acme", "beta"] {
            add_tenant(&app, tenant).await;
        }
        // What a cluster upgraded from before names were scoped holds.
        app.store
            .upsert_secret(minga_state::types::Secret {
                id: "legacy".into(),
                tenant_id: "acme".into(),
                name: "legacy".into(),
                labels: Default::default(),
            })
            .await
            .unwrap();
        let Json(found) = get_secret(
            State(app.clone()),
            caller_in("acme"),
            version_path("legacy"),
        )
        .await
        .unwrap();
        assert_eq!(found.ID, "legacy");
        let error = get_secret(
            State(app.clone()),
            caller_in("beta"),
            version_path("legacy"),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ApiError::NotFound(_)), "{error:?}");
        // It is acme's name: acme cannot make a second one, beta can make its own.
        let error = create_secret(
            State(app.clone()),
            caller_in("acme"),
            body(serde_json::json!({"Name": "legacy"})),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        let (_, Json(own)) = create_secret(
            State(app.clone()),
            caller_in("beta"),
            body(serde_json::json!({"Name": "legacy"})),
        )
        .await
        .unwrap();
        assert_eq!(own.ID, "beta.legacy");
        // A service of acme that names `legacy` gets the stored ID.
        let _ = create_network(
            State(app.clone()),
            caller_in("acme"),
            net_req("n", serde_json::json!({})),
        )
        .await
        .unwrap();
        let (_, Json(service)) = create_service(
            State(app.clone()),
            caller_in("acme"),
            body(named_service("svc", "n", "legacy")),
        )
        .await
        .unwrap();
        let stored = app.store.get_service(&service.ID).await.unwrap().unwrap();
        assert_eq!(stored.secrets[0].secret_id, "legacy");
        assert_eq!(stored.networks, ["acme.n"]);
    }

    #[tokio::test]
    async fn a_v11_snapshot_keeps_its_ownership_and_its_names_still_resolve() {
        let (app, _dir) = app_with_node(1.0).await;
        add_tenant(&app, "acme").await;
        add_tenant(&app, "beta").await;
        let mut service = translate::service_spec_to_state(&spec("app.web", 0)).unwrap();
        service.tenant_id = "acme".into();
        service.secrets = vec![minga_state::types::SecretRef::new(
            "app_db",
            "/run/secrets/db",
        )];
        let snapshot = serde_json::to_value(minga_state::StateSnapshot {
            format_version: minga_state::codec::FORMAT_VERSION,
            exported_at_unix: 0,
            tenants: vec![],
            services: vec![service],
            networks: vec![],
            volumes: vec![],
            secrets: vec![minga_state::types::Secret {
                id: "app_db".into(),
                tenant_id: "acme".into(),
                name: "app_db".into(),
                labels: Default::default(),
            }],
            configs: vec![],
        })
        .unwrap();
        let _ = import_state(
            State(app.clone()),
            caller_in("acme"),
            Query(ImportQuery { overwrite: false }),
            Json(snapshot),
        )
        .await
        .expect("a snapshot of bare IDs imports");
        assert_eq!(
            app.store
                .get_secret("app_db")
                .await
                .unwrap()
                .unwrap()
                .tenant_id,
            "acme"
        );
        assert_eq!(
            app.store
                .get_service("app.web")
                .await
                .unwrap()
                .unwrap()
                .tenant_id,
            "acme"
        );
        let Json(secret) = get_secret(
            State(app.clone()),
            caller_in("acme"),
            version_path("app_db"),
        )
        .await
        .unwrap();
        assert_eq!(secret.ID, "app_db");
        assert!(get_secret(
            State(app.clone()),
            caller_in("beta"),
            version_path("app_db")
        )
        .await
        .is_err());
    }

    #[tokio::test]
    async fn names_are_checked_before_a_tenant_qualifies_them() {
        let (app, _dir) = app_with_node(1.0).await;
        add_tenant(&app, "acme").await;
        for name in ["has space", "-leading", "trailing.", "a/b", &"n".repeat(70)] {
            let error = create_secret(
                State(app.clone()),
                caller_in("acme"),
                body(serde_json::json!({"Name": name})),
            )
            .await
            .unwrap_err();
            assert!(
                matches!(error, ApiError::BadRequest(_)),
                "{name}: {error:?}"
            );
        }
        // The default tenant keeps accepting what it always did.
        let (_, Json(created)) = create_secret(
            State(app.clone()),
            default_caller(),
            body(serde_json::json!({"Name": "has space"})),
        )
        .await
        .unwrap();
        assert_eq!(created.ID, "has space");
    }

    fn tenant_request(id: &str) -> Json<CreateTenantRequest> {
        Json(CreateTenantRequest {
            id: id.into(),
            name: id.into(),
            quotas: Default::default(),
        })
    }

    #[tokio::test]
    async fn a_tenant_whose_reservations_exceed_the_store_is_refused_with_409() {
        let (app, _dir) = app_with_node(1.0).await;
        let bus = app.bus.clone().unwrap();
        // 2 GiB: the shared streams (1 GiB) plus one tenant (1088 MiB) do not fit.
        let store = 2 * 1024 * 1024 * 1024i64;
        bus.set_max_file_store(store);
        let error = create_tenant(State(app.clone()), default_caller(), tenant_request("acme"))
            .await
            .unwrap_err();
        let ApiError::Conflict(message) = &error else {
            panic!("expected 409, got {error:?}");
        };
        let reserved = 1024 * 1024 * 1024i64 + 2 * 512 * 1024 * 1024 + 64 * 1024 * 1024;
        assert!(message.contains(&store.to_string()), "{message}");
        assert!(message.contains(&reserved.to_string()), "{message}");
        assert!(app.store.get_tenant("acme").await.unwrap().is_none());

        // Raising the store cap raises the tenant limit with it (#261).
        bus.set_max_file_store(3 * 1024 * 1024 * 1024);
        let _ = create_tenant(State(app.clone()), default_caller(), tenant_request("acme"))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_deleted_tenant_leaves_no_bus_resources_and_its_id_can_be_reused() {
        let (app, _dir) = app_with_node(1.0).await;
        let bus = app.bus.clone().unwrap();
        let _ = create_tenant(State(app.clone()), default_caller(), tenant_request("acme"))
            .await
            .unwrap();
        assert!(bus.tenant_resources_exist("acme").await.unwrap());

        let status = delete_tenant(State(app.clone()), default_caller(), Path("acme".into()))
            .await
            .unwrap();
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(app.store.get_tenant("acme").await.unwrap().is_none());
        assert!(!bus.tenant_resources_exist("acme").await.unwrap());
        assert!(bus.list_audit("acme", 10).await.unwrap().is_empty());

        // The ID is free again, with a fresh audit trail.
        let _ = create_tenant(State(app.clone()), default_caller(), tenant_request("acme"))
            .await
            .unwrap();
        let trail = bus.list_audit("acme", 10).await.unwrap();
        assert_eq!(trail.len(), 1);
        assert_eq!(trail[0].action, "tenant.create.requested");
    }

    #[tokio::test]
    async fn a_tenant_is_not_created_over_leftover_bus_resources_and_a_second_delete_clears_them() {
        let (app, _dir) = app_with_node(1.0).await;
        let bus = app.bus.clone().unwrap();
        // What a delete that failed on the bus leaves: no tenant, resources.
        bus.configure_tenant_quota("ghost", &Default::default())
            .await
            .unwrap();

        let error = create_tenant(
            State(app.clone()),
            default_caller(),
            tenant_request("ghost"),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        assert!(app.store.get_tenant("ghost").await.unwrap().is_none());

        let status = delete_tenant(State(app.clone()), default_caller(), Path("ghost".into()))
            .await
            .unwrap();
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(!bus.tenant_resources_exist("ghost").await.unwrap());
        let _ = create_tenant(
            State(app.clone()),
            default_caller(),
            tenant_request("ghost"),
        )
        .await
        .unwrap();
    }

    /// `acme`, created through the API, owning one service.
    async fn app_with_a_busy_tenant() -> (Arc<AppState>, tempfile::TempDir) {
        let (app, dir) = app_with_node(1.0).await;
        let _ = create_tenant(State(app.clone()), default_caller(), tenant_request("acme"))
            .await
            .unwrap();
        let mut service = translate::service_spec_to_state(&spec("app.web", 0)).unwrap();
        service.tenant_id = "acme".into();
        app.store.upsert_service(service).await.unwrap();
        (app, dir)
    }

    /// The bus holds the tenant as live: its generation, and no delete.
    async fn assert_tenant_released(app: &AppState, id: &str) {
        let bus = app.bus.as_ref().unwrap();
        let tenant = app.store.get_tenant(id).await.unwrap().unwrap();
        bus.claim_tenant(id, tenant.generation).await.unwrap();
        bus.configure_tenant_quota(id, &tenant.quotas)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn a_refused_tenant_delete_releases_the_tenant_on_the_bus() {
        let (app, _dir) = app_with_a_busy_tenant().await;

        let error = delete_tenant(State(app.clone()), default_caller(), Path("acme".into()))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        assert_tenant_released(&app, "acme").await;
    }

    #[tokio::test]
    async fn a_refused_delete_of_the_default_tenant_releases_it() {
        let (app, _dir) = app_with_node(1.0).await;

        let error = delete_tenant(State(app.clone()), default_caller(), Path("default".into()))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        assert_tenant_released(&app, "default").await;
    }

    #[tokio::test]
    async fn repeating_the_delete_releases_a_busy_tenant_an_unfinished_delete_holds() {
        let (app, _dir) = app_with_a_busy_tenant().await;
        let bus = app.bus.clone().unwrap();
        let generation = app
            .store
            .get_tenant("acme")
            .await
            .unwrap()
            .unwrap()
            .generation;
        // What a delete leaves when it stops before the record: an older
        // build refused with 409, or a manager that crashed.
        bus.begin_tenant_delete("acme", Some(generation))
            .await
            .unwrap()
            .unwrap();
        assert!(bus
            .configure_tenant_quota("acme", &Default::default())
            .await
            .is_err());

        let error = delete_tenant(State(app.clone()), default_caller(), Path("acme".into()))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        assert_tenant_released(&app, "acme").await;
    }

    #[tokio::test]
    async fn releasing_a_refused_delete_applies_the_tenants_saved_quotas() {
        let (app, _dir) = app_with_a_busy_tenant().await;
        let quotas = minga_state::types::TenantQuotas {
            jetstream_age_secs: Some(60),
            ..Default::default()
        };
        app.store
            .update_tenant("acme", "acme".into(), quotas)
            .await
            .unwrap();
        let generation = app
            .store
            .get_tenant("acme")
            .await
            .unwrap()
            .unwrap()
            .generation;
        // A manager that started while the tenant was held: nothing applied.
        let bus = MemoryBus::new();
        let app = Arc::new(AppState::with_bus(app.store.clone(), bus.clone()));
        bus.begin_tenant_delete("acme", Some(generation))
            .await
            .unwrap()
            .unwrap();

        let error = delete_tenant(State(app), default_caller(), Path("acme".into()))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        let applied = bus.configured_quotas("acme").expect("quotas applied");
        assert_eq!(applied.jetstream_age_secs, Some(60));
    }

    #[tokio::test]
    async fn two_creates_of_one_tenant_leave_the_winner_its_bus_resources() {
        let (app, _dir) = app_with_node(1.0).await;
        let bus = app.bus.clone().unwrap();
        let (first, second) = tokio::join!(
            create_tenant(State(app.clone()), default_caller(), tenant_request("race")),
            create_tenant(State(app.clone()), default_caller(), tenant_request("race")),
        );
        let outcomes = [first.is_ok(), second.is_ok()];
        assert_eq!(outcomes.iter().filter(|ok| **ok).count(), 1, "{outcomes:?}");
        // The loser did not roll back what the winner made.
        assert!(app.store.get_tenant("race").await.unwrap().is_some());
        assert!(bus.tenant_resources_exist("race").await.unwrap());
        assert_eq!(bus.list_audit("race", 10).await.unwrap().len(), 1);
    }

    /// `old`, recorded as a tenant from before generations (0), with the bus
    /// held by `on_bus`.
    async fn app_with_a_pre_upgrade_record(on_bus: u64) -> (Arc<AppState>, tempfile::TempDir) {
        let (app, dir) = app_with_node(1.0).await;
        app.store
            .create_tenant(Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: "old".into(),
                name: "old".into(),
                quotas: Default::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();
        let bus = app.bus.clone().unwrap();
        bus.claim_tenant("old", on_bus).await.unwrap();
        bus.configure_tenant_quota("old", &Default::default())
            .await
            .unwrap();
        (app, dir)
    }

    #[tokio::test]
    async fn a_pre_upgrade_tenant_can_still_be_deleted() {
        let (app, _dir) = app_with_a_pre_upgrade_record(0).await;

        let status = delete_tenant(State(app.clone()), default_caller(), Path("old".into()))
            .await
            .unwrap();
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(app.store.get_tenant("old").await.unwrap().is_none());
        let bus = app.bus.as_ref().unwrap();
        assert!(!bus.tenant_resources_exist("old").await.unwrap());
    }

    #[tokio::test]
    async fn a_delete_that_read_a_pre_upgrade_record_leaves_the_successor_alone() {
        // What a stalled delete finds when it resumes: it read generation 0,
        // and another manager has recreated the ID as generation 7 since.
        let (app, _dir) = app_with_a_pre_upgrade_record(7).await;

        let error = delete_tenant(State(app.clone()), default_caller(), Path("old".into()))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        assert!(app.store.get_tenant("old").await.unwrap().is_some());
        let bus = app.bus.as_ref().unwrap();
        assert!(bus.tenant_resources_exist("old").await.unwrap());
    }

    #[test]
    fn only_a_store_refusal_proves_a_tenant_was_not_created() {
        use minga_state::StateError as E;
        assert!(definitely_not_created(&E::QuotaExceeded("tenants".into())));
        assert!(definitely_not_created(&E::InvalidTenant("bad".into())));
        // The tenant exists, made by another request: its resources are not ours to delete.
        assert!(!definitely_not_created(&E::Conflict("exists".into())));
        assert!(!definitely_not_created(&E::NameInUse));
        // A timeout or a lost leader may follow a write that committed.
        assert!(!definitely_not_created(&E::Storage(
            "write timed out".into()
        )));
        assert!(!definitely_not_created(&E::Raft("closed".into())));
        assert!(!definitely_not_created(&E::NotLeader(None)));
    }

    #[tokio::test]
    async fn deleting_an_unknown_tenant_is_not_found_and_creates_nothing() {
        let (app, _dir) = app_with_node(1.0).await;
        let bus = app.bus.clone().unwrap();
        let error = delete_tenant(State(app.clone()), default_caller(), Path("nope".into()))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::NotFound(_)), "{error:?}");
        assert!(!bus.tenant_resources_exist("nope").await.unwrap());
        assert!(bus.list_audit("nope", 10).await.unwrap().is_empty());
        let error = delete_tenant(State(app), default_caller(), Path("bad.id".into()))
            .await
            .unwrap_err();
        assert!(matches!(error, ApiError::BadRequest(_)), "{error:?}");
    }

    #[tokio::test]
    async fn cluster_audit_merges_tenant_trails_by_time() {
        let (app, _dir) = app_with_node(1.0).await;
        app.store
            .create_tenant(Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: "acme".into(),
                name: "Acme".into(),
                quotas: Default::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();
        let bus = app.bus.as_ref().unwrap();
        for (tenant_id, occurred_at_unix) in [("default", 10), ("acme", 20)] {
            bus.append_audit(AuditRecord {
                tenant_id: tenant_id.into(),
                actor: "operator".into(),
                action: "tenant.update".into(),
                resource_path: format!("/tenants/{tenant_id}"),
                occurred_at_unix,
            })
            .await
            .unwrap();
        }

        let Json(records) = list_cluster_audit(State(app), Query(AuditQuery { limit: Some(1) }))
            .await
            .unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].tenant_id, "acme");
    }

    #[tokio::test]
    async fn agent_usage_is_tenant_scoped_and_operator_output_is_aggregate_only() {
        let (app, _dir) = app_with_node(1.0).await;
        let bus = app.bus.as_ref().unwrap();
        for (tenant_id, customer_id, request_id) in [
            ("default", "customer-a", "request-a"),
            ("acme", "customer-b", "request-b"),
        ] {
            bus.publish_usage(&UsageEvent {
                request_id: request_id.into(),
                tenant_id: tenant_id.into(),
                service_id: "inference".into(),
                task_id: format!("{tenant_id}.task"),
                customer_id: customer_id.into(),
                route: "primary".into(),
                requested_model: "model-a".into(),
                answered_model: "model-a".into(),
                input_tokens: 3,
                output_tokens: 5,
                cache_hit: false,
                latency_ms: 10,
                status: 200,
                occurred_at_unix_ms: 100,
                cost_micros: Some(7),
            })
            .await
            .unwrap();
        }

        let tenant_caller = Extension(Caller {
            name: "tenant".into(),
            role: crate::auth::ApiRole::Admin,
            tenant_id: Some("default".into()),
            cluster_operator: false,
        });
        let Json(AgentUsageResponse::Tenant { events }) = agent_usage(
            State(app.clone()),
            tenant_caller,
            Query(AgentUsageQuery {
                customer: None,
                since_unix_ms: Some(0),
                limit: Some(100),
            }),
        )
        .await
        .unwrap() else {
            panic!("tenant caller must receive usage events");
        };
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].tenant_id, "default");

        let operator = Extension(Caller {
            name: "operator".into(),
            role: crate::auth::ApiRole::Admin,
            tenant_id: None,
            cluster_operator: true,
        });
        let Json(AgentUsageResponse::Cluster { tenants }) = agent_usage(
            State(app.clone()),
            operator.clone(),
            Query(AgentUsageQuery {
                customer: None,
                since_unix_ms: Some(0),
                limit: None,
            }),
        )
        .await
        .unwrap() else {
            panic!("cluster operator must receive aggregate totals");
        };
        assert_eq!(tenants.len(), 2);
        let json = serde_json::to_value(&tenants[0]).unwrap();
        assert!(json.get("request_count").is_some());
        assert!(json.get("totals").is_none());
        assert!(json.get("customer_id").is_none());

        assert!(agent_usage(
            State(app),
            operator,
            Query(AgentUsageQuery {
                customer: Some("customer-a".into()),
                since_unix_ms: Some(0),
                limit: None,
            }),
        )
        .await
        .is_err());
    }

    fn spec(name: &str, nano_cpus: i64) -> models::ServiceSpec {
        serde_json::from_value(serde_json::json!({
            "Name": name,
            "TaskTemplate": {
                "ContainerSpec": {"Image": "nginx:latest"},
                "Resources": {"Limits": {"NanoCPUs": nano_cpus}}
            },
            "Mode": {"Replicated": {"Replicas": 1}}
        }))
        .unwrap()
    }

    fn net_req(name: &str, body: serde_json::Value) -> Json<models::NetworkCreateRequest> {
        let mut v = serde_json::json!({"Name": name});
        v.as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        Json(serde_json::from_value(v).unwrap())
    }

    fn default_caller() -> Extension<Caller> {
        Extension(Caller {
            name: "test".into(),
            role: crate::auth::ApiRole::Admin,
            tenant_id: Some("default".into()),
            cluster_operator: false,
        })
    }

    #[tokio::test]
    async fn operator_registered_node_accepts_tenant_assignment_and_defaults_to_default() {
        let (app, _dir) = app_with_node(1.0).await;
        app.store
            .create_tenant(minga_state::types::Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: "acme".into(),
                name: "Acme".into(),
                quotas: Default::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();

        let tenant_request = serde_json::from_value(serde_json::json!({
            "id": 2,
            "address": "127.0.0.1:50052",
            "tenant_id": "acme"
        }))
        .unwrap();
        let _response = create_node(State(app.clone()), default_caller(), Json(tenant_request))
            .await
            .unwrap();
        let registered = app.store.get_node(2).await.unwrap().unwrap();
        assert_eq!(registered.tenant_id, "acme");

        let default_request = serde_json::from_value(serde_json::json!({
            "id": 3,
            "address": "127.0.0.1:50053"
        }))
        .unwrap();
        let _response = create_node(State(app.clone()), default_caller(), Json(default_request))
            .await
            .unwrap();
        let registered = app.store.get_node(3).await.unwrap().unwrap();
        assert_eq!(registered.tenant_id, minga_state::types::DEFAULT_TENANT_ID);

        let unknown_tenant_request = serde_json::from_value(serde_json::json!({
            "id": 4,
            "address": "127.0.0.1:50054",
            "tenant_id": "missing"
        }))
        .unwrap();
        assert!(matches!(
            create_node(
                State(app.clone()),
                default_caller(),
                Json(unknown_tenant_request)
            )
            .await,
            Err(ApiError::NotFound(_))
        ));
    }

    #[tokio::test]
    async fn deleting_node_revokes_its_bus_user_before_removing_it() {
        let (base, _dir) = app_with_node(1.0).await;
        let issuer = Arc::new(crate::nats_credentials::test_issuer("default"));
        let (public_key, _) = issuer.issue("default", 1).unwrap();
        base.store
            .set_node_nats_user_public_key(1, Some(public_key.clone()))
            .await
            .unwrap();
        let bus = minga_bus::memory::MemoryBus::new();
        let app = Arc::new(
            AppState::with_bus(base.store.clone(), bus).with_nats_credential_issuer(issuer),
        );

        assert_eq!(
            remove_node(
                State(app.clone()),
                default_caller(),
                Path(("v1.41".into(), "1".into())),
            )
            .await
            .unwrap(),
            StatusCode::NO_CONTENT
        );
        assert!(app.store.get_node(1).await.unwrap().is_none());
        assert!(app
            .store
            .get_tenant("default")
            .await
            .unwrap()
            .unwrap()
            .nats_revoked_user_public_keys
            .contains(&public_key));
    }

    #[tokio::test]
    async fn new_leader_republishes_stored_revocations_once_per_term() {
        use nats_jwt_rs::{account::Account, Claims};

        let (base, _dir) = app_with_node(1.0).await;
        let issuer = Arc::new(crate::nats_credentials::test_issuer("default"));
        let (public_key, _) = issuer.issue("default", 1).unwrap();
        base.store
            .record_nats_user_revocation(public_key.clone())
            .await
            .unwrap();
        let bus = minga_bus::memory::MemoryBus::new();
        let app =
            AppState::with_bus(base.store.clone(), bus.clone()).with_nats_credential_issuer(issuer);

        assert!(!sync_nats_revocations(&app, false, false).await);
        assert!(bus.account_claim_updates().is_empty());
        assert!(sync_nats_revocations(&app, true, false).await);
        assert!(sync_nats_revocations(&app, true, true).await);
        let updates = bus.account_claim_updates();
        assert_eq!(updates.len(), 1, "one publish per leadership term");
        let claim = Claims::<Account>::decode(&updates[0]).unwrap();
        assert!(claim.nats.revocations.unwrap().contains_key(&public_key));
    }

    #[tokio::test]
    async fn a_restore_refuses_the_nats_credentials_its_backup_revoked() {
        use nats_jwt_rs::{account::Account, Claims};

        let (source, _source_dir) = app_with_node(1.0).await;
        let issuer = Arc::new(crate::nats_credentials::test_issuer("default"));
        let (public_key, _) = issuer.issue("default", 1).unwrap();
        source
            .store
            .record_nats_user_revocation(public_key.clone())
            .await
            .unwrap();
        let snapshot = serde_json::to_value(source.store.export().await.unwrap()).unwrap();

        // A fresh cluster with the same account key, already past its leader's
        // once-per-term publish.
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            StateStore::open(1, "127.0.0.1:0", dir.path(), BTreeMap::new())
                .await
                .unwrap(),
        );
        let bus = MemoryBus::new();
        let app =
            Arc::new(AppState::with_bus(store, bus.clone()).with_nats_credential_issuer(issuer));
        let import = |snapshot: serde_json::Value| {
            import_state(
                State(app.clone()),
                default_caller(),
                Query(ImportQuery { overwrite: false }),
                Json(snapshot),
            )
        };
        // A key that is not an NKey would stop every later claim from signing.
        let mut bad = snapshot.clone();
        bad["tenants"][0]["nats_revoked_user_public_keys"] = serde_json::json!(["UBAD"]);
        assert!(matches!(import(bad).await, Err(ApiError::BadRequest(_))));
        let _ = import(snapshot).await.unwrap();

        let updates = bus.account_claim_updates();
        let claim = Claims::<Account>::decode(updates.last().expect("a claim update")).unwrap();
        assert!(claim.nats.revocations.unwrap().contains_key(&public_key));
    }

    /// A cluster with a bus, a NATS signer and an import caller, and a snapshot
    /// of another cluster whose `default` revoked one NATS user key. The
    /// snapshot also holds a `web` service when `with_service`.
    async fn restore_fixture(
        with_service: bool,
    ) -> (
        Arc<AppState>,
        Arc<MemoryBus>,
        serde_json::Value,
        String,
        tempfile::TempDir,
    ) {
        let (source, _source_dir) = app_with_node(1.0).await;
        let issuer = Arc::new(crate::nats_credentials::test_issuer("default"));
        let (public_key, _) = issuer.issue("default", 1).unwrap();
        source
            .store
            .record_nats_user_revocation(public_key.clone())
            .await
            .unwrap();
        let mut snapshot = serde_json::to_value(source.store.export().await.unwrap()).unwrap();
        if with_service {
            let service = translate::service_spec_to_state(&spec("web", 0)).unwrap();
            snapshot["services"] = serde_json::json!([service]);
        }
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            StateStore::open(1, "127.0.0.1:0", dir.path(), BTreeMap::new())
                .await
                .unwrap(),
        );
        let bus = MemoryBus::new();
        let app =
            Arc::new(AppState::with_bus(store, bus.clone()).with_nats_credential_issuer(issuer));
        (app, bus, snapshot, public_key, dir)
    }

    async fn import_snapshot(
        app: &Arc<AppState>,
        snapshot: serde_json::Value,
        overwrite: bool,
    ) -> ApiResult<Json<serde_json::Value>> {
        import_state(
            State(app.clone()),
            default_caller(),
            Query(ImportQuery { overwrite }),
            Json(snapshot),
        )
        .await
    }

    fn claim_revokes(jwt: &str, public_key: &str) -> bool {
        use nats_jwt_rs::{account::Account, Claims};
        Claims::<Account>::decode(jwt)
            .unwrap()
            .nats
            .revocations
            .is_some_and(|revoked| revoked.contains_key(public_key))
    }

    #[tokio::test]
    async fn a_restored_default_quota_reaches_the_bus_streams() {
        let (app, bus, mut snapshot, _key, _dir) = restore_fixture(false).await;
        snapshot["tenants"][0]["quotas"]["jetstream_age_secs"] = serde_json::json!(60);
        let _ = import_snapshot(&app, snapshot, false).await.unwrap();
        let configured = bus
            .configured_quotas("default")
            .expect("default configured");
        assert_eq!(configured.jetstream_age_secs, Some(60));
    }

    #[tokio::test]
    async fn an_import_without_a_default_record_leaves_the_default_bus_quota_alone() {
        let (app, bus, mut snapshot, _key, _dir) = restore_fixture(true).await;
        snapshot["tenants"] = serde_json::json!([]);
        let _ = import_snapshot(&app, snapshot, false).await.unwrap();
        assert!(bus.configured_quotas("default").is_none());
    }

    #[tokio::test]
    async fn a_failed_revocation_publish_says_the_import_committed_and_is_retried() {
        let (app, bus, snapshot, key, _dir) = restore_fixture(true).await;
        bus.fail_account_claim_updates(true);
        let error = import_snapshot(&app, snapshot, false).await.unwrap_err();
        let ApiError::Unavailable(message) = &error else {
            panic!("expected a 503, got {error:?}");
        };
        assert!(message.contains("committed"), "{message}");
        assert!(message.contains("service web"), "{message}");
        assert!(message.contains("revoked NATS user keys"), "{message}");
        assert!(app.store.get_service("web").await.unwrap().is_some());

        // The leader already published this term, yet it publishes again.
        bus.fail_account_claim_updates(false);
        assert!(sync_nats_revocations(&app, true, true).await);
        let updates = bus.account_claim_updates();
        assert!(claim_revokes(updates.last().expect("a claim update"), &key));
        // And only once: the flag is cleared by the publish.
        let before = bus.account_claim_updates().len();
        assert!(sync_nats_revocations(&app, true, true).await);
        assert_eq!(bus.account_claim_updates().len(), before);
    }

    #[tokio::test]
    async fn a_partial_import_still_publishes_the_revocations_it_stored() {
        let (app, bus, snapshot, key, _dir) = restore_fixture(true).await;
        let default = app.store.get_tenant("default").await.unwrap().unwrap();
        let quotas = minga_state::types::TenantQuotas {
            services: Some(0),
            ..default.quotas
        };
        app.store
            .update_tenant("default", default.name, quotas)
            .await
            .unwrap();
        let error = import_snapshot(&app, snapshot, false).await.unwrap_err();
        let ApiError::Conflict(message) = &error else {
            panic!("expected the partial-import 409, got {error:?}");
        };
        assert!(message.contains("stopped partway"), "{message}");
        assert!(message.contains("revoked NATS keys"), "{message}");
        let updates = bus.account_claim_updates();
        assert!(claim_revokes(updates.last().expect("a claim update"), &key));
    }

    #[tokio::test]
    async fn a_partial_import_that_cannot_publish_keeps_its_report_and_the_retry() {
        let (app, bus, snapshot, _key, _dir) = restore_fixture(true).await;
        let default = app.store.get_tenant("default").await.unwrap().unwrap();
        let quotas = minga_state::types::TenantQuotas {
            services: Some(0),
            ..default.quotas
        };
        app.store
            .update_tenant("default", default.name, quotas)
            .await
            .unwrap();
        bus.fail_account_claim_updates(true);
        let error = import_snapshot(&app, snapshot, false).await.unwrap_err();
        let ApiError::Conflict(message) = &error else {
            panic!("expected the partial-import 409, got {error:?}");
        };
        assert!(message.contains("stopped partway"), "{message}");
        assert!(message.contains("tenant quota exceeded"), "{message}");
        assert!(message.contains("were not published"), "{message}");
        bus.fail_account_claim_updates(false);
        assert!(sync_nats_revocations(&app, true, true).await);
        assert_eq!(bus.account_claim_updates().len(), 1);
    }

    /// A follower of a 3-node cluster that knows its leader, and the other
    /// stores and directories that keep the cluster alive.
    async fn follower_of_a_cluster() -> (
        Arc<StateStore>,
        Vec<Arc<StateStore>>,
        Vec<tempfile::TempDir>,
    ) {
        let ports: [std::net::TcpListener; 3] =
            std::array::from_fn(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
        let addrs = ports.map(|port| port.local_addr().unwrap().to_string());
        let dirs: [tempfile::TempDir; 3] = std::array::from_fn(|_| tempfile::tempdir().unwrap());
        let open = |i: usize| {
            let peers = (0..3)
                .filter(|&j| j != i)
                .map(|j| (j as u64 + 1, addrs[j].clone()))
                .collect();
            StateStore::open(i as u64 + 1, &addrs[i], dirs[i].path(), peers)
        };
        let (one, two, three) = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::try_join!(open(0), open(1), open(2))
        })
        .await
        .expect("the cluster starts")
        .unwrap();
        let stores = [Arc::new(one), Arc::new(two), Arc::new(three)];
        let mut follower = None;
        for _ in 0..200 {
            for store in &stores {
                if !store.is_leader().await && store.current_leader().await.is_some() {
                    follower = Some(store.clone());
                }
            }
            if follower.is_some() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let follower = follower.expect("a follower that knows its leader");
        (follower, stores.to_vec(), dirs.into())
    }

    #[tokio::test]
    async fn a_new_tenants_revoked_keys_are_published_when_default_has_none() {
        let (app, bus, mut snapshot, key, _dir) = restore_fixture(false).await;
        snapshot["tenants"] = serde_json::json!([{
            "id": "acme",
            "name": "Acme",
            "quotas": {},
            "created_at": 1,
            "generation": 1,
            "nats_revoked_user_public_keys": [key],
        }]);
        let _ = import_snapshot(&app, snapshot, false).await.unwrap();
        let acme = app.store.get_tenant("acme").await.unwrap().unwrap();
        assert_eq!(
            acme.nats_revoked_user_public_keys,
            std::slice::from_ref(&key)
        );
        let updates = bus.account_claim_updates();
        assert!(claim_revokes(updates.last().expect("a claim update"), &key));
    }

    #[tokio::test]
    async fn a_follower_refuses_a_file_with_revoked_keys_before_writing() {
        let (_app, _bus, snapshot, _key, _dir) = restore_fixture(true).await;
        let (follower, _cluster, _dirs) = follower_of_a_cluster().await;
        let issuer = Arc::new(crate::nats_credentials::test_issuer("default"));
        let app = Arc::new(
            AppState::with_bus(follower, MemoryBus::new()).with_nats_credential_issuer(issuer),
        );
        let error = import_snapshot(&app, snapshot, false).await.unwrap_err();
        let ApiError::Unavailable(message) = &error else {
            panic!("expected a 503, got {error:?}");
        };
        assert!(message.contains("Raft leader"), "{message}");
        assert!(app.store.get_service("web").await.unwrap().is_none());
    }

    /// Proves the quota comes from the import, not from the follower's replica,
    /// only as far as replication is quick enough to leave a window: the test
    /// cannot hold a follower back, so it passes on a replica that has caught up.
    #[tokio::test]
    async fn a_follower_applies_the_quota_its_import_wrote_to_the_bus() {
        let (_app, _bus, mut snapshot, _key, _dir) = restore_fixture(false).await;
        snapshot["tenants"][0]["nats_revoked_user_public_keys"] = serde_json::json!([]);
        snapshot["tenants"][0]["quotas"]["jetstream_age_secs"] = serde_json::json!(60);
        let (follower, _cluster, _dirs) = follower_of_a_cluster().await;
        let bus = MemoryBus::new();
        let app = Arc::new(AppState::with_bus(follower, bus.clone()));
        let _ = import_snapshot(&app, snapshot, false).await.unwrap();
        let configured = bus
            .configured_quotas("default")
            .expect("default configured");
        assert_eq!(configured.jetstream_age_secs, Some(60));
    }

    #[tokio::test]
    async fn an_import_that_stops_before_the_default_quota_leaves_the_bus_quota_alone() {
        let (app, bus, mut snapshot, _key, _dir) = restore_fixture(true).await;
        snapshot["tenants"][0]["quotas"]["jetstream_age_secs"] = serde_json::json!(60);
        let default = app.store.get_tenant("default").await.unwrap().unwrap();
        let quotas = minga_state::types::TenantQuotas {
            services: Some(0),
            ..default.quotas
        };
        app.store
            .update_tenant("default", default.name, quotas)
            .await
            .unwrap();
        // The service write fails first, so the file's quota is never stored.
        let error = import_snapshot(&app, snapshot, false).await.unwrap_err();
        assert!(matches!(error, ApiError::Conflict(_)), "{error:?}");
        assert!(bus.configured_quotas("default").is_none());
    }

    #[tokio::test]
    async fn an_audit_failure_after_a_tenant_was_created_names_the_tenant() {
        let (app, bus, mut snapshot, _key, _dir) = restore_fixture(true).await;
        snapshot["tenants"] = serde_json::json!([{
            "id": "acme",
            "name": "Acme",
            "quotas": {},
            "created_at": 1,
            "generation": 1,
            "nats_revoked_user_public_keys": [],
        }]);
        // `acme` is provisioned; then the audit line of the service's owner fails.
        bus.fail_audit("default");
        let error = import_snapshot(&app, snapshot, false).await.unwrap_err();
        let ApiError::Conflict(message) = &error else {
            panic!("expected the partial-import 409, got {error:?}");
        };
        assert!(message.contains("tenant acme"), "{message}");
        assert!(app.store.get_tenant("acme").await.unwrap().is_some());
        assert!(app.store.get_service("web").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn deleting_node_fails_closed_when_revocation_bus_is_missing() {
        let (base, _dir) = app_with_node(1.0).await;
        let issuer = Arc::new(crate::nats_credentials::test_issuer("default"));
        let (public_key, _) = issuer.issue("default", 1).unwrap();
        base.store
            .set_node_nats_user_public_key(1, Some(public_key.clone()))
            .await
            .unwrap();
        let app = Arc::new(AppState::new(base.store.clone()).with_nats_credential_issuer(issuer));

        {
            let guard = NODE_CREDENTIALS.lock().await;
            assert!(matches!(
                revoke_nats_user(&app, &public_key, &guard).await,
                Err(ApiError::Unavailable(_))
            ));
        }
        assert!(matches!(
            remove_node(
                State(app.clone()),
                default_caller(),
                Path(("v1.41".into(), "1".into())),
            )
            .await,
            Err(ApiError::Unavailable(_))
        ));
        assert!(app.store.get_node(1).await.unwrap().is_some());
    }
    #[tokio::test]
    async fn reissuing_node_credentials_revokes_the_previous_nkey() {
        let (base, _dir) = app_with_node(1.0).await;
        let issuer = Arc::new(crate::nats_credentials::test_issuer("default"));
        let key = Arc::new(JoinTokenKey::from_bytes(&[9; 32]).unwrap());
        let bus = minga_bus::memory::MemoryBus::new();
        let app = Arc::new(
            AppState::with_bus(base.store.clone(), bus)
                .with_join_token_key(key)
                .with_nats_credential_issuer(issuer),
        );

        let Json(first) =
            issue_node_join_token(State(app.clone()), default_caller(), Path("1".into()))
                .await
                .unwrap();
        let old_public_key = app
            .store
            .get_node(1)
            .await
            .unwrap()
            .unwrap()
            .nats_user_public_key
            .unwrap();
        let Json(second) =
            issue_node_join_token(State(app.clone()), default_caller(), Path("1".into()))
                .await
                .unwrap();

        assert_ne!(first.credentials, second.credentials);
        assert_eq!(
            app.store
                .get_tenant("default")
                .await
                .unwrap()
                .unwrap()
                .nats_revoked_user_public_keys,
            vec![old_public_key.clone()]
        );
        let new_public_key = app
            .store
            .get_node(1)
            .await
            .unwrap()
            .unwrap()
            .nats_user_public_key
            .unwrap();
        assert_ne!(new_public_key, old_public_key);
    }
    #[tokio::test]
    async fn node_join_token_is_signed_for_the_preregistered_tenant() {
        let (mut app, _dir) = app_with_node(1.0).await;
        let key = Arc::new(JoinTokenKey::from_bytes(&[5; 32]).unwrap());
        Arc::get_mut(&mut app).unwrap().join_token_key = Some(key.clone());
        Arc::get_mut(&mut app).unwrap().nats_credential_issuer =
            Some(Arc::new(crate::nats_credentials::test_issuer("acme")));
        app.store
            .create_tenant(Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: "acme".into(),
                name: "Acme".into(),
                quotas: Default::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();
        let request = serde_json::from_value(serde_json::json!({
            "id": 2,
            "address": "127.0.0.1:50052",
            "tenant_id": "acme"
        }))
        .unwrap();
        let _ = create_node(State(app.clone()), default_caller(), Json(request))
            .await
            .unwrap();

        let Json(response) =
            issue_node_join_token(State(app.clone()), default_caller(), Path("2".into()))
                .await
                .unwrap();
        let claims = key
            .verify(&response.token, 2, minga_state::types::unix_now())
            .unwrap();
        assert!(response.credentials.contains("BEGIN NATS USER JWT"));
        let registered = app.store.get_node(2).await.unwrap().unwrap();
        assert!(registered.nats_user_public_key.is_some());
        assert_eq!(response.tenant_id, "acme");
        assert_eq!(claims.tenant_id, "acme");
        assert_eq!(claims.node_id, response.node_id);
    }
    #[tokio::test]
    async fn overlapping_ipam_subnet_does_not_disclose_other_networks() {
        let (app, _dir) = app_with_node(1.0).await;
        let ipam = |s: &str| serde_json::json!({"IPAM": {"Config": [{"Subnet": s}]}});
        let _ = create_network(
            State(app.clone()),
            default_caller(),
            net_req("a", ipam("10.100.5.0/24")),
        )
        .await
        .expect("first subnet is free");
        let err = create_network(
            State(app.clone()),
            default_caller(),
            net_req("b", ipam("10.100.5.128/25")),
        )
        .await
        .unwrap_err();
        let ApiError::Conflict(msg) = err else {
            panic!("want 409, got {err:?}");
        };
        assert_eq!(msg, "network subnet overlaps an existing cluster network");
        assert!(app.store.get_network("b").await.unwrap().is_none());
        let _ = create_network(
            State(app.clone()),
            default_caller(),
            net_req("c", ipam("10.100.6.0/24")),
        )
        .await
        .expect("non-overlapping subnet");
    }

    #[tokio::test]
    async fn network_subnet_outside_the_overlay_is_refused() {
        let (app, _dir) = app_with_node(1.0).await;
        let ipam = |s: &str| serde_json::json!({"IPAM": {"Config": [{"Subnet": s}]}});
        for (name, subnet) in [
            ("outside", "192.168.1.0/24"),
            ("wide", "10.0.0.0/8"),
            ("mesh", "10.200.0.0/24"),
            ("host", "10.100.5.7/32"),
            ("tiny", "10.100.5.0/29"),
        ] {
            let err = create_network(
                State(app.clone()),
                default_caller(),
                net_req(name, ipam(subnet)),
            )
            .await
            .unwrap_err();
            assert!(matches!(err, ApiError::BadRequest(_)), "{subnet}: {err:?}");
            assert!(app.store.get_network(name).await.unwrap().is_none());
        }
        let _ = create_network(
            State(app.clone()),
            default_caller(),
            net_req("inside", ipam("10.100.5.0/28")),
        )
        .await
        .expect("a /28 inside the supernet");
    }

    #[tokio::test]
    async fn unknown_network_driver_option_is_refused() {
        let (app, _dir) = app_with_node(1.0).await;
        let opts = |k: &str| serde_json::json!({"Options": {k: "1"}});
        let _ = create_network(
            State(app.clone()),
            default_caller(),
            net_req("a", opts("encrypted")),
        )
        .await
        .expect("encrypted is accepted");
        let err = create_network(
            State(app.clone()),
            default_caller(),
            net_req("b", opts("com.docker.network.mtu")),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ApiError::BadRequest(_)), "{err:?}");
    }

    fn egress_policy(secret: &str) -> minga_state::types::EgressPolicy {
        minga_state::types::EgressPolicy {
            required: false,
            routes: vec![minga_state::types::EgressRoute {
                name: "primary".into(),
                upstream_url: "https://api.example".into(),
                auth: Some(minga_state::types::EgressAuth::AwsSigv4 {
                    access_key_secret: "default-key".into(),
                    secret_key_secret: "default-key".into(),
                    session_token_secret: Some(secret.into()),
                    region: "us-east-1".into(),
                    service: "bedrock".into(),
                }),
                fallback: vec![],
                input_price_micros_per_million: None,
                output_price_micros_per_million: None,
            }],
            models: vec![],
        }
    }

    #[tokio::test]
    async fn a_docker_update_keeps_the_stored_host_ip_of_an_unchanged_port() {
        let (app, _dir) = app_with_node(1.0).await;
        let port = |published: u16, host_ip: Option<&str>| minga_state::types::PortMapping {
            host_ip: host_ip.map(|ip| ip.parse().unwrap()),
            target: 80,
            published: Some(published),
            protocol: "tcp".into(),
            mode: minga_state::types::PortMode::Ingress,
        };
        let mut svc = translate::service_spec_to_state(&spec("web", 0)).unwrap();
        svc.ports = vec![port(18080, Some("127.0.0.1")), port(18081, None)];
        app.store.upsert_service(svc.clone()).await.unwrap();

        // A Docker client drops the field it does not know.
        let mut docker = translate::service_to_docker(&svc).Spec;
        for port in &mut docker.EndpointSpec.as_mut().unwrap().Ports {
            port.HostIP = None;
        }
        let update = |docker: models::ServiceSpec| {
            update_service(
                State(app.clone()),
                default_caller(),
                Path(("v1.41".to_string(), "web".to_string())),
                Query(
                    serde_json::from_value::<models::ServiceUpdateQuery>(serde_json::json!({}))
                        .unwrap(),
                ),
                Json(docker),
            )
        };
        let _ = update(docker.clone()).await.expect("unrelated update");
        let stored = app.store.get_service("web").await.unwrap().unwrap();
        let hosts: Vec<_> = stored.ports.iter().map(|p| p.host_ip).collect();
        assert_eq!(hosts, [Some("127.0.0.1".parse().unwrap()), None]);

        // A port the update moves to another published port is a new port: no address is inherited.
        docker.EndpointSpec.as_mut().unwrap().Ports[0].PublishedPort = Some(18090);
        let _ = update(docker).await.expect("update that moves a port");
        let stored = app.store.get_service("web").await.unwrap().unwrap();
        assert_eq!(stored.ports[0].published, Some(18090));
        assert_eq!(stored.ports[0].host_ip, None);

        // A client that knows the field decides: `minga deploy` sets and clears it.
        for host_ip in [Some("127.0.0.1"), None] {
            svc.ports = vec![port(18080, host_ip)];
            let _ = update(translate::service_to_docker(&svc).Spec)
                .await
                .expect("update that names the address");
            let stored = app.store.get_service("web").await.unwrap().unwrap();
            assert_eq!(stored.ports, svc.ports);
        }
    }

    #[tokio::test]
    async fn egress_route_secrets_of_another_tenant_are_not_declared() {
        let (app, _dir) = app_with_node(1.0).await;
        let mut node = app.store.get_node(1).await.unwrap().unwrap();
        node.labels.insert(
            minga_state::types::EGRESS_PROXY_NODE_LABEL.into(),
            "true".into(),
        );
        app.store.upsert_node(node).await.unwrap();
        app.store
            .create_tenant(Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: "acme".into(),
                name: "Acme".into(),
                quotas: Default::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();
        for (id, tenant_id) in [("default-key", "default"), ("acme-key", "acme")] {
            app.store
                .upsert_secret(minga_state::types::Secret {
                    id: id.into(),
                    tenant_id: tenant_id.into(),
                    name: id.into(),
                    labels: Default::default(),
                })
                .await
                .unwrap();
        }

        // Snapshot import.
        let mut svc = translate::service_spec_to_state(&spec("web", 0)).unwrap();
        svc.egress = Some(egress_policy("acme-key"));
        let snapshot = |svc: &StateService| {
            serde_json::to_value(minga_state::StateSnapshot {
                format_version: minga_state::codec::FORMAT_VERSION,
                exported_at_unix: 0,
                tenants: vec![],
                services: vec![svc.clone()],
                networks: vec![],
                volumes: vec![],
                secrets: vec![],
                configs: vec![],
            })
            .unwrap()
        };
        let err = import_state(
            State(app.clone()),
            default_caller(),
            Query(ImportQuery { overwrite: false }),
            Json(snapshot(&svc)),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ApiError::NotFound(_)), "{err:?}");
        assert!(app.store.get_service("web").await.unwrap().is_none());

        // Docker API create carries the policy in its label.
        let mut docker = translate::service_to_docker(&svc).Spec;
        let err = create_service(State(app.clone()), default_caller(), Json(docker.clone()))
            .await
            .unwrap_err();
        // Another tenant's secret and an absent one get the same answer, apart
        // from the name the caller wrote.
        let ApiError::BadRequest(foreign) = err else {
            panic!("want a not-declared answer, got {err:?}");
        };
        let mut absent_svc = svc.clone();
        absent_svc.egress = Some(egress_policy("absent-key"));
        let absent_spec = translate::service_to_docker(&absent_svc).Spec;
        let ApiError::BadRequest(absent) =
            create_service(State(app.clone()), default_caller(), Json(absent_spec))
                .await
                .unwrap_err()
        else {
            panic!("an absent secret is not declared");
        };
        assert_eq!(
            foreign.replace("acme-key", "X"),
            absent.replace("absent-key", "X")
        );

        // The caller's own secrets pass the ownership check.
        svc.egress = Some(egress_policy("default-key"));
        let _ = import_state(
            State(app.clone()),
            default_caller(),
            Query(ImportQuery { overwrite: false }),
            Json(snapshot(&svc)),
        )
        .await
        .expect("own egress secrets import");

        // An update without the egress label keeps the stored policy.
        docker.Labels.remove(translate::EGRESS_LABEL);
        let _ = update_service(
            State(app.clone()),
            default_caller(),
            Path(("v1.41".to_string(), "web".to_string())),
            Query(
                serde_json::from_value::<models::ServiceUpdateQuery>(serde_json::json!({}))
                    .unwrap(),
            ),
            Json(docker),
        )
        .await
        .expect("update without the egress label");
        assert_eq!(
            app.store.get_service("web").await.unwrap().unwrap().egress,
            svc.egress
        );

        // An agent cannot carry the policy, neither inherited on update nor
        // imported.
        let mut agent = svc.clone();
        agent.agent = Some(Box::new(minga_state::types::AgentSpec::default()));
        let mut docker = translate::service_to_docker(&agent).Spec;
        docker.Labels.remove(translate::EGRESS_LABEL);
        let err = update_service(
            State(app.clone()),
            default_caller(),
            Path(("v1.41".to_string(), "web".to_string())),
            Query(
                serde_json::from_value::<models::ServiceUpdateQuery>(serde_json::json!({}))
                    .unwrap(),
            ),
            Json(docker),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ApiError::BadRequest(_)), "{err:?}");
        assert!(app
            .store
            .get_service("web")
            .await
            .unwrap()
            .unwrap()
            .agent
            .is_none());
        // Import applies the deploy rules to the policy itself.
        let mut long = svc.clone();
        long.id = "long".into();
        long.name = "long".into();
        long.egress.as_mut().unwrap().routes[0].name = "r".repeat(257);
        let err = import_state(
            State(app.clone()),
            default_caller(),
            Query(ImportQuery { overwrite: false }),
            Json(snapshot(&long)),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ApiError::BadRequest(_)), "{err:?}");
        assert!(app.store.get_service("long").await.unwrap().is_none());

        agent.id = "bot".into();
        agent.name = "bot".into();
        let err = import_state(
            State(app.clone()),
            default_caller(),
            Query(ImportQuery { overwrite: false }),
            Json(snapshot(&agent)),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, ApiError::BadRequest(_)), "{err:?}");
        assert!(app.store.get_service("bot").await.unwrap().is_none());
    }
    #[tokio::test]
    async fn create_and_update_reject_excessive_replicas_before_placement() {
        let (app, _dir) = app_with_node(1.0).await;
        let _ = create_service(State(app.clone()), default_caller(), Json(spec("web", 0)))
            .await
            .unwrap();
        let original = app.store.get_service("web").await.unwrap().unwrap();
        for replicas in [1001, u64::from(u32::MAX) + 1, u64::MAX] {
            for mode in [
                models::ServiceMode::Replicated { Replicas: replicas },
                models::ServiceMode::ReplicatedJob { Replicas: replicas },
            ] {
                // Placement would refuse this CPU request with 409; admission must return 400.
                let mut create_spec = spec("rejected", 2_000_000_000);
                create_spec.Mode = Some(mode.clone());
                let error = create_service(State(app.clone()), default_caller(), Json(create_spec))
                    .await
                    .unwrap_err();
                assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);

                let mut update_spec = spec("web", 2_000_000_000);
                update_spec.Mode = Some(mode);
                let error = update_service(
                    State(app.clone()),
                    default_caller(),
                    Path(("v1.41".to_owned(), "web".to_owned())),
                    Query(serde_json::from_value(serde_json::json!({})).unwrap()),
                    Json(update_spec),
                )
                .await
                .unwrap_err();
                assert_eq!(error.into_response().status(), StatusCode::BAD_REQUEST);
                assert!(app.store.get_service("rejected").await.unwrap().is_none());
                assert_eq!(
                    app.store.get_service("web").await.unwrap().unwrap(),
                    original
                );
            }
        }
    }

    #[tokio::test]
    async fn create_and_update_refuse_unimplemented_hardening_json_with_bad_request() {
        let (app, _dir) = app_with_node(1.0).await;
        let cases = [
            (
                "privileges",
                "Privileges",
                serde_json::json!({"CredentialSpec": {"Config": "credentialspec.json"}}),
            ),
            (
                "privileges-seccomp",
                "Privileges",
                serde_json::json!({"Seccomp": {"Mode": "custom", "Profile": "{}"}}),
            ),
            (
                "privileges-apparmor",
                "Privileges",
                serde_json::json!({"AppArmor": {"Mode": "disabled"}}),
            ),
            (
                "capability-drop",
                "CapabilityDrop",
                serde_json::json!(["CAP_NOT_ONE"]),
            ),
            (
                "ulimits",
                "Ulimits",
                serde_json::json!([{"Name": "nofile", "Soft": 1024, "Hard": 2048}]),
            ),
            ("pids", "Pids", serde_json::json!(4097)),
        ];
        for (name, field, value) in cases {
            let mut payload = serde_json::json!({
                "Name": format!("rejected-{name}"),
                "TaskTemplate": {
                    "ContainerSpec": {"Image": "nginx:latest"},
                    "Resources": {"Limits": {}}
                }
            });
            let target = if field == "Pids" {
                &mut payload["TaskTemplate"]["Resources"]["Limits"]
            } else {
                &mut payload["TaskTemplate"]["ContainerSpec"]
            };
            target[field] = value;
            let create_spec: models::ServiceSpec = serde_json::from_value(payload).unwrap();
            let err = create_service(State(app.clone()), default_caller(), Json(create_spec))
                .await
                .unwrap_err();
            assert_eq!(
                err.into_response().status(),
                axum::http::StatusCode::BAD_REQUEST,
                "{name} ({field})"
            );
            assert!(
                app.store
                    .get_service(&format!("rejected-{name}"))
                    .await
                    .unwrap()
                    .is_none(),
                "{name} ({field})"
            );
        }

        let no_new_privileges: models::ServiceSpec = serde_json::from_value(serde_json::json!({
            "Name": "nnp-enabled",
            "TaskTemplate": {
                "ContainerSpec": {
                    "Image": "nginx:latest",
                    "Privileges": {"NoNewPrivileges": true}
                }
            }
        }))
        .unwrap();
        let _ = create_service(
            State(app.clone()),
            default_caller(),
            Json(no_new_privileges),
        )
        .await
        .unwrap();
        assert!(app
            .store
            .get_service("nnp-enabled")
            .await
            .unwrap()
            .is_some());

        let _ = create_service(State(app.clone()), default_caller(), Json(spec("web", 0)))
            .await
            .unwrap();
        let update_spec: models::ServiceSpec = serde_json::from_value(serde_json::json!({
            "Name": "web",
            "TaskTemplate": {
                "ContainerSpec": {
                    "Image": "alpine:latest",
                    "Init": true
                }
            }
        }))
        .unwrap();
        let err = update_service(
            State(app.clone()),
            default_caller(),
            Path(("v1.41".to_string(), "web".to_string())),
            Query(
                serde_json::from_value::<models::ServiceUpdateQuery>(serde_json::json!({}))
                    .unwrap(),
            ),
            Json(update_spec),
        )
        .await
        .unwrap_err();
        assert_eq!(
            err.into_response().status(),
            axum::http::StatusCode::BAD_REQUEST
        );
        assert_eq!(
            app.store.get_service("web").await.unwrap().unwrap().image,
            "nginx:latest"
        );
    }

    /// Regression for the cross-tenant existence oracle: a service that
    /// references a secret owned by another tenant must get the same answer
    /// as one referencing an undeclared secret (ADR 0008 §2).
    #[tokio::test]
    async fn foreign_secret_reference_gets_the_same_answer_as_an_absent_one() {
        let (app, _dir) = app_with_node(1.0).await;
        app.store
            .create_tenant(Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: "acme".into(),
                name: "Acme".into(),
                quotas: Default::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();
        app.store
            .upsert_secret(minga_state::types::Secret {
                id: "acme-key".into(),
                tenant_id: "acme".into(),
                name: "acme-key".into(),
                labels: Default::default(),
            })
            .await
            .unwrap();

        let svc_with = |secret_id: &str| {
            let mut svc = translate::service_spec_to_state(&spec("web", 0)).unwrap();
            svc.secrets = vec![minga_state::types::SecretRef::new(
                secret_id,
                "/run/secrets/key",
            )];
            svc
        };

        let foreign = check_service_secrets(&app, "default", &svc_with("acme-key"))
            .await
            .unwrap_err();
        let absent = check_service_secrets(&app, "default", &svc_with("missing-key"))
            .await
            .unwrap_err();
        assert!(
            matches!(foreign, ApiError::BadRequest(_)),
            "foreign secret must be indistinguishable from an absent one: {foreign:?}"
        );
        assert_eq!(
            foreign.to_string().replace("acme-key", "<id>"),
            absent.to_string().replace("missing-key", "<id>"),
            "status and message must match apart from the caller-supplied name"
        );

        // The owner's own secret still passes the check.
        check_service_secrets(&app, "acme", &svc_with("acme-key"))
            .await
            .expect("own secret");
    }

    /// AC2: a tenant's own missing secret returns 404 on inspect and on delete,
    /// not 400 or 200. This is distinct from the cross-tenant oracle fix above.
    #[tokio::test]
    async fn own_missing_secret_returns_404_on_inspect_and_delete() {
        let (app, _dir) = app_with_node(1.0).await;
        // Inspect: get_secret on a name that was never created.
        let inspect_err = get_secret(
            State(app.clone()),
            default_caller(),
            version_path("does-not-exist"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(inspect_err, ApiError::NotFound(_)),
            "inspect of own missing secret must be 404, got {inspect_err:?}"
        );
        // Delete: delete_secret on a name that was never created.
        let delete_err = delete_secret(
            State(app.clone()),
            default_caller(),
            version_path("does-not-exist"),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(delete_err, ApiError::NotFound(_)),
            "delete of own missing secret must be 404, got {delete_err:?}"
        );
    }

    #[tokio::test]
    async fn update_excludes_the_services_own_tasks_from_capacity() {
        let (app, _dir) = app_with_node(1.0).await;

        // web takes half the node's CPU and (simulated) is running there.
        let _ = create_service(
            State(app.clone()),
            default_caller(),
            Json(spec("web", 500_000_000)),
        )
        .await
        .expect("web should fit");
        app.store
            .upsert_task(Task {
                id: "web.1".to_string(),
                tenant_id: "default".to_string(),
                service_id: "web".to_string(),
                node_id: 1,
                state: TaskState::Running,
                spec: TaskSpec {
                    resources: ResourceSpec {
                        cpus: 0.5,
                        memory_bytes: 0,
                        gpus: 0,
                    },
                    ..Default::default()
                },
                restarts: 0,
                running_since_unix: None,
                last_error: None,
                last_exit_code: None,
            })
            .await
            .unwrap();

        // Another service asking for more than the remaining 0.5 CPU fails.
        let err = create_service(
            State(app.clone()),
            default_caller(),
            Json(spec("other", 600_000_000)),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, ApiError::Conflict(m) if m == "service cannot be placed with current cluster capacity or constraints"),
            "expected a generic placement conflict, got {err:?}"
        );
        // Updating web itself may use up to the full node: its own task's
        // capacity is freed by the replacement.
        let _ = update_service(
            State(app.clone()),
            default_caller(),
            Path(("v1.41".to_string(), "web".to_string())),
            Query(
                serde_json::from_value::<models::ServiceUpdateQuery>(serde_json::json!({}))
                    .unwrap(),
            ),
            Json(spec("web", 900_000_000)),
        )
        .await
        .expect("update may reuse the capacity of the task it replaces");
        assert!(
            app.store
                .get_service("web")
                .await
                .unwrap()
                .unwrap()
                .previous
                .is_some(),
            "a compliant spec stays the rollback target"
        );

        // A stored agent with an egress policy (admitted before the check)
        // must not become the rollback target of a compliant update.
        let mut legacy = app.store.get_service("web").await.unwrap().unwrap();
        legacy.agent = Some(Box::default());
        legacy.egress = Some(Default::default());
        app.store.upsert_service(legacy).await.unwrap();
        let _ = update_service(
            State(app.clone()),
            default_caller(),
            Path(("v1.41".to_string(), "web".to_string())),
            Query(
                serde_json::from_value::<models::ServiceUpdateQuery>(serde_json::json!({}))
                    .unwrap(),
            ),
            Json(spec("web", 800_000_000)),
        )
        .await
        .expect("the new spec has no agent");
        let updated = app.store.get_service("web").await.unwrap().unwrap();
        assert!(updated.agent.is_none() && updated.previous.is_none());

        // But not more than the whole node.
        let err = update_service(
            State(app.clone()),
            default_caller(),
            Path(("v1.41".to_string(), "web".to_string())),
            Query(
                serde_json::from_value::<models::ServiceUpdateQuery>(serde_json::json!({}))
                    .unwrap(),
            ),
            Json(spec("web", 1_500_000_000)),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&err, ApiError::Conflict(m) if m == "service cannot be placed with current cluster capacity or constraints"),
            "expected a generic placement conflict, got {err:?}"
        );
    }

    fn ingress_service(tenant_id: &str, published: u16) -> StateService {
        StateService {
            is_job: false,
            id: format!("svc-{tenant_id}"),
            tenant_id: tenant_id.to_string(),
            name: format!("svc-{tenant_id}"),
            image: "nginx:latest".to_string(),
            replicas: 1,
            mode: minga_state::types::ServiceMode::Replicated,
            constraints: Vec::new(),
            env: HashMap::new(),
            ports: vec![minga_state::types::PortMapping {
                host_ip: None,
                target: 443,
                published: Some(published),
                protocol: "tcp".to_string(),
                mode: minga_state::types::PortMode::Ingress,
            }],
            networks: Vec::new(),
            resources: ResourceSpec::default(),
            agent: None,
            egress: None,
            restart_policy: Default::default(),
            secrets: Vec::new(),
            command: Vec::new(),
            entrypoint: Vec::new(),
            labels: HashMap::new(),
            healthcheck: None,
            mounts: Vec::new(),
            user: None,
            update: Default::default(),
            rollback: None,
            previous: None,
            stop_grace_period_secs: None,
            stop_signal: None,
            hardening: Default::default(),
            extra_hosts: Vec::new(),
        }
    }

    fn worker_node(id: u64, tenant_id: &str, reserved: &[u16]) -> ClusterNode {
        ClusterNode {
            id,
            address: format!("127.0.0.1:{}", 50051 + id),
            labels: HashMap::new(),
            status: NodeStatus::Active,
            capacity: ResourceSpec {
                cpus: 4.0,
                memory_bytes: 8 << 30,
                gpus: 0,
            },
            wg_public_key: None,
            wg_endpoint: None,
            overlay_ip: None,
            tenant_id: tenant_id.to_string(),
            last_seen_unix: None,
            role: Default::default(),
            reserved_ports: reserved
                .iter()
                .map(|port| minga_state::types::ReservedPort {
                    port: *port,
                    protocol: "tcp".to_string(),
                })
                .collect(),
            nats_user_public_key: None,
        }
    }

    #[test]
    fn cross_tenant_reserved_port_does_not_block_ingress() {
        let service = ingress_service("acme", 443);
        let nodes = vec![worker_node(1, "default", &[443])];
        assert!(
            validate_ingress_ports(&service, &[], &nodes).is_ok(),
            "a port tenant `default` reserved on its own node must not block tenant `acme` ingress"
        );
    }

    #[test]
    fn same_tenant_reserved_port_still_blocks_ingress() {
        let service = ingress_service("acme", 443);
        let nodes = vec![worker_node(1, "acme", &[443])];
        assert_eq!(
            validate_ingress_ports(&service, &[], &nodes),
            Err("ingress port is reserved on a cluster node".to_owned())
        );
    }

    // AC1: a service in tenant `beta` publishing port 443 must not block
    // an independent service in tenant `acme` publishing the same port.
    #[test]
    fn cross_tenant_service_on_same_ingress_port_is_admitted() {
        let existing = ingress_service("beta", 443);
        let incoming = ingress_service("acme", 443);
        assert!(
            validate_ingress_ports(&incoming, &[existing], &[]).is_ok(),
            "cross-tenant ingress port overlap must not block admission"
        );
    }

    // AC2: same-tenant collision is still rejected with a descriptive error.
    #[test]
    fn same_tenant_service_on_same_ingress_port_is_rejected() {
        let mut existing = ingress_service("acme", 443);
        existing.id = "svc-acme-other".to_string();
        let incoming = ingress_service("acme", 443);
        let err = validate_ingress_ports(&incoming, &[existing], &[]);
        assert!(
            err.is_err(),
            "same-tenant ingress port overlap must be rejected"
        );
    }

    // AC3: the rejection for a same-tenant collision must not carry
    // another tenant's identifiers.  Here the services slice contains
    // both a cross-tenant service and a same-tenant blocker; the error
    // returned must only mention the same-tenant service, never the
    // cross-tenant one.
    #[test]
    fn same_tenant_409_does_not_leak_other_tenant_identifiers() {
        let cross_tenant = ingress_service("beta", 443);
        let mut same_tenant_blocker = ingress_service("acme", 443);
        same_tenant_blocker.id = "svc-acme-other".to_string();
        same_tenant_blocker.name = "svc-acme-other".to_string();
        let incoming = ingress_service("acme", 443);
        let err = validate_ingress_ports(&incoming, &[cross_tenant, same_tenant_blocker], &[])
            .unwrap_err();
        assert!(
            !err.contains("beta"),
            "409 body must not name the other tenant; got: {err}"
        );
        assert!(
            !err.contains("svc-beta"),
            "409 body must not name the other tenant's service; got: {err}"
        );
    }

    #[tokio::test]
    async fn service_admission_scopes_reserved_ports_to_the_service_tenant() {
        let dir = tempfile::tempdir().unwrap();
        let store = Arc::new(
            StateStore::open(1, "127.0.0.1:0", dir.path(), BTreeMap::new())
                .await
                .unwrap(),
        );
        store
            .create_tenant(Tenant {
                nats_revoked_user_public_keys: Vec::new(),
                id: "acme".into(),
                name: "acme".into(),
                quotas: TenantQuotas::default(),
                created_at: 1,
                generation: 0,
            })
            .await
            .unwrap();
        // Tenant `default` reserves 443 on its node; tenant `acme` does not.
        store
            .upsert_node(worker_node(1, "default", &[443]))
            .await
            .unwrap();
        store
            .upsert_node(worker_node(2, "acme", &[]))
            .await
            .unwrap();
        let app = Arc::new(AppState::with_bus(store, MemoryBus::new()));

        // The admission every write path runs (create, update and
        // change-request approval) must not see the other tenant's
        // reservation.
        let service = ingress_service("acme", 443);
        ensure_placeable(&app, &service, None).await.expect(
            "tenant `acme` ingress on 443 must pass while only tenant `default` reserves it",
        );

        // Once `acme`'s own node reserves the port, admission refuses.
        app.store
            .upsert_node(worker_node(2, "acme", &[443]))
            .await
            .unwrap();
        let err = ensure_placeable(&app, &service, None)
            .await
            .expect_err("tenant `acme`'s own reservation must block its ingress on 443");
        assert!(
            matches!(&err, ApiError::Conflict(m) if m == "ingress port is reserved on a cluster node"),
            "expected the reserved-port conflict, got {err:?}"
        );
    }

    /// import_state uses `?` to propagate store errors, so `From<StateError>` owns the
    /// message. Confirm it returns the fixed generic string — not the inner service-ID
    /// message produced by `published_port_conflict` — when a port collision occurs.
    #[tokio::test]
    async fn import_port_conflict_returns_generic_message() {
        let (app, _dir) = app_with_node(1.0).await;

        // Plant a service on port 9090 via the store directly (bypasses placement checks
        // that need a node with capacity; we only need a stored port reservation).
        let existing = ingress_service("default", 9090);
        app.store.upsert_service(existing.clone()).await.unwrap();

        // Build a snapshot with a *different* service claiming the same port.
        let mut conflicting = ingress_service("default", 9090);
        conflicting.id = "svc-conflicting".to_owned();
        conflicting.name = "svc-conflicting".to_owned();
        let snapshot = serde_json::to_value(minga_state::StateSnapshot {
            format_version: minga_state::codec::FORMAT_VERSION,
            exported_at_unix: 0,
            tenants: vec![],
            services: vec![conflicting],
            networks: vec![],
            volumes: vec![],
            secrets: vec![],
            configs: vec![],
        })
        .unwrap();

        let err = import_state(
            State(app.clone()),
            default_caller(),
            Query(ImportQuery { overwrite: true }),
            Json(snapshot),
        )
        .await
        .unwrap_err();

        // Must be a 409 Conflict with the exact generic string.
        assert!(
            matches!(&err, ApiError::Conflict(m) if m == "published port conflicts with another cluster service"),
            "import port-conflict must return the generic message, got {err:?}"
        );
        // The message must not contain any service ID.
        let msg = err.to_string();
        assert!(
            !msg.contains("svc-"),
            "message must not name a service ID, got {msg:?}"
        );
    }
}
