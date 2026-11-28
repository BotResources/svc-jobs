use br_core_auth::{AuthMethod, Passport, PassportClaims};
use br_core_events::UserId;
use chrono::{DateTime, Utc};
use uuid::Uuid;

use crate::domain::attempts::{AttemptNumber, MaxAttempts};
use crate::domain::config::RunnerConfig;
use crate::domain::fleet::run_duration::MaxRunDuration;
use crate::domain::ids::{
    ClaimId, JobId, ManualRetryId, PlanDeclarationId, ResolutionId, RetryScheduleId, RunId,
    SourceEntityId, StartId,
};
use crate::domain::job::parts::{JobDeletion, ManualRetryRecord};
use crate::domain::job::resolution::JobResolution;
use crate::domain::job::{Job, JobCall, JobState};
use crate::domain::keys::{DisplayName, InstanceKey, ProducerKey, RunnerTypeKey, StepLabel};
use crate::domain::ownership::JobOwner;
use crate::domain::passport::JobPassport;
use crate::domain::priority::{JobPriority, Priority};
use crate::domain::references::KnownUser;
use crate::domain::requester::Requester;
use crate::domain::run::failure::{RunFailureKind, RunFailureReport};
use crate::domain::run::parts::{
    RetrySchedule, RunReservation, RunStart, RunTerminal, RunnerInstanceReference,
};
use crate::domain::run::plan::{DeclarationNumber, RunPlan, RunPlanItem};
use crate::domain::run::step::{Step, StepIndex};
use crate::domain::run::{Run, RunState};

pub fn ts(offset: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000 + offset, 0).expect("fixture timestamp is in range")
}

pub fn job_id() -> JobId {
    JobId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn run_id() -> RunId {
    RunId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn resolution_id() -> ResolutionId {
    ResolutionId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn schedule_id() -> RetryScheduleId {
    RetryScheduleId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn manual_retry_id() -> ManualRetryId {
    ManualRetryId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn start_id() -> StartId {
    StartId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn claim_id() -> ClaimId {
    ClaimId::new(Uuid::now_v7()).expect("not nil")
}

pub fn declaration_id() -> PlanDeclarationId {
    PlanDeclarationId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn source_entity_id() -> SourceEntityId {
    SourceEntityId::new(Uuid::now_v7()).expect("uuid v7")
}

pub fn runner_type() -> RunnerTypeKey {
    RunnerTypeKey::new("analyst").expect("valid runner type")
}

pub fn producer() -> ProducerKey {
    ProducerKey::new("projects").expect("valid producer")
}

pub fn instance() -> RunnerInstanceReference {
    RunnerInstanceReference::new(runner_type(), InstanceKey::new("pod-7").expect("valid key"))
}

pub fn service_passport() -> JobPassport {
    passport_of(Passport::service(Uuid::from_u128(7), PassportClaims::new()))
}

pub fn user_passport(known: &KnownUser) -> JobPassport {
    passport_of(human_passport(known.id().0))
}

pub fn human_passport(user_id: Uuid) -> Passport {
    Passport::human(
        user_id,
        false,
        true,
        AuthMethod::Jwt,
        None,
        PassportClaims::new(),
    )
}

pub fn passport_of(passport: Passport) -> JobPassport {
    let document = serde_json::to_value(passport).expect("a Passport serializes");
    JobPassport::from_document(document).expect("valid passport")
}

pub fn user() -> KnownUser {
    KnownUser::new(
        UserId(Uuid::now_v7()),
        DisplayName::new("Operator").expect("valid name"),
    )
    .expect("uuid v7")
}

pub fn report(kind: RunFailureKind) -> RunFailureReport {
    RunFailureReport::platform(kind, "provider_unavailable").expect("valid report")
}

pub fn plan(labels: &[&str]) -> RunPlan {
    let items = labels
        .iter()
        .enumerate()
        .map(|(index, label)| {
            RunPlanItem::new(
                StepIndex::new(u32::try_from(index).expect("small plan")),
                StepLabel::new(label).expect("valid label"),
            )
        })
        .collect();
    RunPlan::new(declaration_id(), DeclarationNumber::FIRST, ts(0), items).expect("valid plan")
}

mod job_builder;
mod run_builder;

pub use job_builder::JobBuilder;
pub use run_builder::RunBuilder;

/// The instant a fixture block ends: an hour after `ts(0)`, the instant the
/// quota decisions of the fixtures are taken at.
pub fn blocked_until() -> DateTime<Utc> {
    ts(3_600)
}

/// Where quota refuses a new Job, now, for a user the bucket blocks until
/// [`blocked_until`], in `mode`.
pub fn blocked_in(mode: crate::domain::quota::QuotaMode) -> crate::domain::quota::RefusedPlaces {
    crate::domain::quota::QuotaEnforcement::on(mode).refused_places(
        Some(&user()),
        crate::domain::quota::QuotaStanding::Listed {
            blocked_until: blocked_until(),
        },
        ts(0),
    )
}
