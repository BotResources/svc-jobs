use bc_jobs::JobsError;
use bc_jobs::ports::PortError;
use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Contention {
    WriteRace,
    LockTimeout,
}

#[derive(Debug, Error)]
pub enum ServiceError {
    #[error("missing_configuration: {key}")]
    MissingConfiguration { key: &'static str },

    #[error("invalid_configuration: {key}={value}")]
    Configuration { key: &'static str, value: String },

    #[error(transparent)]
    Domain(#[from] JobsError),

    #[error("job_not_found")]
    JobNotFound,

    #[error("runner_type_not_found")]
    RunnerTypeNotFound,

    #[error("concurrent_modification")]
    Contended(Contention),

    #[error("restart_not_due")]
    RestartNotDue,

    /// A value the database refuses as data (see `db::hydrate::is_data_exception`):
    /// permanent, whatever the number of attempts.
    #[error("unstorable_value: {0}")]
    Unstorable(String),

    #[error("infrastructure_failure: {0}")]
    Infra(String),
}

impl ServiceError {
    pub fn write_race() -> Self {
        Self::Contended(Contention::WriteRace)
    }

    pub fn is_write_race(&self) -> bool {
        matches!(self, Self::Contended(Contention::WriteRace))
    }

    /// Whether a later attempt of the same work may succeed: an unavailable
    /// dependency or a lost race. A refusal of the domain, an unknown Job or a
    /// bad setting stays the same however often it is tried.
    pub fn is_transient(&self) -> bool {
        match self {
            Self::Infra(_) | Self::Contended(_) => true,
            Self::MissingConfiguration { .. }
            | Self::Configuration { .. }
            | Self::Domain(_)
            | Self::JobNotFound
            | Self::RunnerTypeNotFound
            | Self::RestartNotDue
            | Self::Unstorable(_) => false,
        }
    }
}

impl From<PortError> for ServiceError {
    fn from(error: PortError) -> Self {
        match error {
            PortError::StoredStateRejected(domain) => Self::Domain(domain),
            PortError::ConcurrentModification => Self::write_race(),
            PortError::TreeLockTimeout => Self::Contended(Contention::LockTimeout),
            PortError::Unstorable { detail } => Self::Unstorable(detail),
            other => Self::Infra(other.to_string()),
        }
    }
}

impl From<sqlx::Error> for ServiceError {
    fn from(error: sqlx::Error) -> Self {
        if crate::db::hydrate::is_write_race(&error) {
            return Self::write_race();
        }
        if crate::db::hydrate::is_data_exception(&error) {
            return Self::Unstorable(error.to_string());
        }
        Self::Infra(error.to_string())
    }
}

/// A statement of the outbox is classified like any other statement: a lost
/// race stays contention, a value refused as data stays permanent.
impl From<br_util_nats_fabric::OutboxStoreError> for ServiceError {
    fn from(error: br_util_nats_fabric::OutboxStoreError) -> Self {
        match error {
            br_util_nats_fabric::OutboxStoreError::Sql(sql) => Self::from(sql),
            other => Self::Infra(other.to_string()),
        }
    }
}

impl From<serde_json::Error> for ServiceError {
    fn from(error: serde_json::Error) -> Self {
        Self::Domain(JobsError::from(error))
    }
}

impl From<br_util_nats_fabric::FabricError> for ServiceError {
    fn from(error: br_util_nats_fabric::FabricError) -> Self {
        Self::Infra(error.to_string())
    }
}

impl From<br_core_integration::CoordError> for ServiceError {
    fn from(error: br_core_integration::CoordError) -> Self {
        Self::Infra(error.to_string())
    }
}

#[cfg(test)]
mod tests;
