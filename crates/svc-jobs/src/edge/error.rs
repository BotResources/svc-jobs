use bc_jobs::JobsError;
use bc_jobs::ports::PortError;
use br_util_graphql::EdgeError;

use crate::error::ServiceError;

pub fn edge_error(error: impl Into<ServiceError>) -> async_graphql::Error {
    of_service(error.into()).into()
}

pub fn of_service(error: ServiceError) -> EdgeError {
    match error {
        ServiceError::Domain(domain) => of_domain(&domain),
        ServiceError::JobNotFound => EdgeError::not_found().with_reason("job_not_found"),
        ServiceError::RunnerTypeNotFound => {
            EdgeError::not_found().with_reason("runner_type_not_found")
        }
        ServiceError::Contended(_) => EdgeError::conflict().with_reason("concurrent_modification"),
        ServiceError::Infra(detail) => EdgeError::internal(detail),
        other => EdgeError::internal(other.to_string()),
    }
}

pub fn of_port(error: PortError) -> EdgeError {
    match error {
        PortError::StoredStateRejected(domain) => of_domain(&domain),
        PortError::ConcurrentModification | PortError::TreeLockTimeout => {
            EdgeError::conflict().with_reason("concurrent_modification")
        }
        PortError::Unavailable { detail } | PortError::Unstorable { detail } => {
            EdgeError::internal(detail)
        }
    }
}

pub fn of_domain(error: &JobsError) -> EdgeError {
    let base = match error {
        JobsError::NotUuidV7 { .. }
        | JobsError::BlankValue { .. }
        | JobsError::InvalidSegment { .. }
        | JobsError::ValueTooLong { .. }
        | JobsError::InvalidDuration { .. }
        | JobsError::OutOfRange { .. }
        | JobsError::CancelledRetentionAboveRetention { .. }
        | JobsError::InvalidJitter
        | JobsError::InvalidRetryFactor
        | JobsError::NotAJsonObject { .. }
        | JobsError::PassportMalformed
        | JobsError::PassportUserMismatch
        | JobsError::PassportParentMismatch
        | JobsError::InitialJobMismatch
        | JobsError::ParentNotOfRun
        | JobsError::ModeRequired
        | JobsError::CallerAddressNotHeld
        | JobsError::CallerAddressNotOfRun
        | JobsError::PayloadTooLarge { .. }
        | JobsError::ContextConflict { .. }
        | JobsError::InvalidContext { .. }
        | JobsError::ContextTooLarge { .. }
        | JobsError::PayloadNotUploaded
        | JobsError::PayloadUploaderMismatch
        | JobsError::ActingRunMissing
        | JobsError::PassportRequired
        | JobsError::EmptyPlan
        | JobsError::DuplicatePlanStepIndex { .. }
        | JobsError::InvalidPriority { .. }
        | JobsError::MaxAttemptsAboveCeiling { .. } => EdgeError::bad_user_input(),

        JobsError::JobIdConflict { .. }
        | JobsError::SelfReference { .. }
        | JobsError::SuccessorStillActive { .. }
        | JobsError::ManualRetryAlreadyStarted { .. }
        | JobsError::ManualRetryConflict { .. }
        | JobsError::StaleFailedResolution { .. }
        | JobsError::JobAlreadyDeleted
        | JobsError::RunAlreadyInFlight { .. } => EdgeError::conflict(),

        JobsError::JobAlreadyTerminal { .. }
        | JobsError::JobNotTerminal { .. }
        | JobsError::JobNotFailed { .. }
        | JobsError::JobNotInProgress { .. }
        | JobsError::JobDeleted
        | JobsError::TreeScrubbed
        | JobsError::RequestDataErased
        | JobsError::JobStillActive
        | JobsError::InactivityTimeoutNotReached { .. }
        | JobsError::ParentJobTerminal { .. }
        | JobsError::ParentJobDeleted { .. }
        | JobsError::RetryBudgetExhausted { .. }
        | JobsError::RetryNotScheduled
        | JobsError::RetryNotDue { .. }
        | JobsError::RunNotStarted { .. }
        | JobsError::ActingRunNotLive
        | JobsError::RunWithinMaxDuration { .. }
        | JobsError::RunnerTypeUnavailable { .. }
        | JobsError::NoFreeCapacity { .. }
        | JobsError::RunnerTypeRetired { .. }
        | JobsError::MaxRunDurationNotSet { .. }
        | JobsError::MaxPriorityNotSet { .. }
        | JobsError::RunnerTypeNotActive { .. }
        | JobsError::RunnerTypeNotDeprecated { .. }
        | JobsError::RunnerTypeAlreadyActive
        | JobsError::RunnerTypeHasNonTerminalJobs { .. }
        | JobsError::RunnerTypeHasRecentTerminalRuns { .. }
        | JobsError::RunnerTypeHasNoLiveInstances
        | JobsError::RunnerTypeMismatch { .. }
        | JobsError::InstanceNotLive { .. }
        | JobsError::InstanceUnknown { .. }
        | JobsError::InstanceDraining { .. }
        | JobsError::NotClaimMode { .. }
        | JobsError::NotPushMode { .. }
        | JobsError::RunNotReserved { .. }
        | JobsError::ReservationWithinDelay { .. }
        | JobsError::TriggerNotStranded { .. }
        | JobsError::StaleLoss { .. }
        | JobsError::QuotaExhausted { .. } => EdgeError::invalid_state(),

        JobsError::RunNotFound { .. } | JobsError::ParentJobUnknown { .. } => {
            EdgeError::not_found()
        }

        JobsError::NotOwner
        | JobsError::NotRequester
        | JobsError::RunnerNotWorkingTheJob
        | JobsError::NotPlatformAdministrator
        | JobsError::NotSuperUser
        | JobsError::NotActiveHuman
        | JobsError::NotJobUser
        | JobsError::NotRunnerService => EdgeError::forbidden(),

        JobsError::CorruptState { .. }
        | JobsError::UnknownEnumValue { .. }
        | JobsError::Serialization { .. } => EdgeError::internal(error.code()),
    };
    let named = base.with_reason(error.code());
    if params_name_internal_state(error) {
        return named;
    }
    with_params(named, error)
}

fn params_name_internal_state(error: &JobsError) -> bool {
    matches!(error, JobsError::StaleLoss { .. })
}

fn with_params(mut edge: EdgeError, error: &JobsError) -> EdgeError {
    if let Some(fields) = error.params().as_object() {
        for (key, value) in fields {
            edge = edge.with_param(
                key.clone(),
                match value {
                    serde_json::Value::String(text) => text.clone(),
                    other => other.to_string(),
                },
            );
        }
    }
    edge
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn a_stale_loss_reaches_the_edge_without_naming_a_presence_session() {
        let error = JobsError::StaleLoss {
            instance_key: "pod-7".to_owned(),
            observed_session_id: Uuid::now_v7(),
            live_session_id: Uuid::now_v7(),
        };
        let edge = of_domain(&error);
        assert_eq!(edge.reason_code(), Some("stale_loss"));
        assert!(edge.params().is_empty());
    }

    #[test]
    fn an_ordinary_refusal_still_carries_the_params_its_code_needs() {
        let error = JobsError::RetryBudgetExhausted {
            attempts: 3,
            max_attempts: 3,
        };
        let edge = of_domain(&error);
        assert_eq!(edge.reason_code(), Some("retry_budget_exhausted"));
        assert_eq!(edge.params().get("attempts").map(String::as_str), Some("3"));
    }
}
