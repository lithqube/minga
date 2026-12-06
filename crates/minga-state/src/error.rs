//! Errors from the state store.

use thiserror::Error;

#[derive(Debug, Error)]
pub enum StateError {
    #[error("raft fatal error: {0}")]
    Fatal(String),

    #[error("raft API error: {0}")]
    Raft(String),

    #[error("storage error: {0}")]
    Storage(String),

    #[error("this manager is not the Raft leader; retry against {}", leader_hint(*.0))]
    NotLeader(Option<u64>),

    #[error("io error: {0}")]
    Io(#[from] std::io::Error),

    #[error("serialization error: {0}")]
    Serde(String),

    /// No manager can be added until this leader has purged the log an older
    /// build wrote. Retryable.
    #[error(
        "cannot add a manager yet: this leader's Raft log still holds entries an earlier build \
         wrote (up to index {floor}), and a new manager that replayed them could end up with \
         different state. Retry once this manager logs \"purged the Raft log an older build \
         wrote\"; that happens by itself, usually within seconds of its start"
    )]
    LogPurgePending { floor: u64 },
    /// A manager membership operation was refused or conflicted.
    #[error("{0}")]
    Membership(String),
    /// A tenant name or ID failed validation.
    #[error("{0}")]
    InvalidTenant(String),
    /// A tenant lookup or mutation referenced an unknown tenant.
    #[error("{0} not found")]
    NotFound(String),
    /// An import would replace services that already exist.
    #[error("services already exist: {0} (import with overwrite to replace them)")]
    Conflict(String),
    /// A removal of an object that something still uses.
    #[error("{0}")]
    InUse(String),
    /// A service publishes a port that it or another service already holds.
    #[error("{0}")]
    PortConflict(String),
    /// The ID already names an object owned by another tenant. The message
    /// never says whose, so it cannot be used to probe other tenants.
    #[error("name is already in use")]
    NameInUse,
    /// A network subnet overlaps another network's. The message never says
    /// whose, so it cannot be used to probe other tenants.
    #[error("network subnet overlaps an existing cluster network")]
    SubnetOverlap,
    /// A tenant resource limit rejected a desired-state write.
    #[error("tenant quota exceeded: {0}")]
    QuotaExceeded(String),
    /// A change to the apply-rule level was refused.
    #[error("{0}")]
    ApplyRules(String),
    /// A portable snapshot this build cannot read.
    #[error("{0}")]
    BadSnapshot(String),
    /// An import that stopped after its first write. Every import write is an
    /// upsert, so importing the same file again with overwrite finishes it.
    /// `written` cannot tell an object the import created from one it
    /// replaced, so removing them undoes the import only if it replaced none.
    /// Revoked NATS keys it added stay either way.
    #[error(
        "{error}; the import stopped partway after writing {}. Fix the cause and import the \
         same file again with overwrite to finish. To undo it instead, remove the ones it \
         created, but only if it replaced nothing: a replaced object, and `default`, come \
         back only from a backup taken before the import. Revoked NATS user keys it added \
         stay revoked: removing objects or importing an earlier file does not lift them",
        written.join(", ")
    )]
    PartialImport {
        written: Vec<String>,
        error: Box<StateError>,
    },
}

fn leader_hint(leader: Option<u64>) -> String {
    match leader {
        Some(id) => format!("manager {id}"),
        None => "the leader once one is elected".into(),
    }
}

impl StateError {
    pub(crate) fn storage(msg: impl Into<String>) -> Self {
        Self::Storage(msg.into())
    }
}
