//! The manual retry of a blocked user's Job: the command and the affordance
//! take the same decision.

use super::*;
use crate::domain::access::{PlatformRole, PrincipalFacts, PrincipalKind};
use crate::domain::actions::Availability;
use crate::domain::actions::job::MANUAL_RETRY;
use crate::domain::quota::{QuotaMode, RefusedPlaces};
use crate::fixtures::{blocked_in, blocked_until};

fn super_user() -> PrincipalFacts {
    PrincipalFacts::new(PrincipalKind::Human, true, PlatformRole::SuperUser)
}

fn quota_refusal() -> JobsError {
    JobsError::QuotaExhausted {
        blocked_until: blocked_until(),
    }
}

/// The command's outcome and the affordance's, for one predecessor.
fn command_and_affordance(
    predecessor: &Job,
    parent: ParentContext<'_>,
    quota: RefusedPlaces,
) -> (Result<ManualRetryOutcome, JobsError>, Availability) {
    let resolution = predecessor.resolution().expect("a failed Job").id();
    let commanded = manual_retry(predecessor, parent, command(resolution), quota);
    let listed = predecessor
        .affordances(parent, quota, &super_user())
        .unwrap()
        .into_iter()
        .find(|affordance| affordance.action() == MANUAL_RETRY)
        .expect("the retry is always listed");
    let afforded = if listed.allowed() {
        Availability::Available
    } else {
        Availability::Blocked {
            reason_code: listed.reason_code().unwrap().to_owned(),
            params: listed.params().cloned().unwrap_or_default(),
        }
    };
    (commanded, afforded)
}

#[test]
fn a_blocked_user_s_top_job_is_refused_a_retry_by_the_command_and_its_affordance_alike() {
    // Given: a FAILED Job with no parent, its user blocked in each mode
    let predecessor = failed_predecessor(resolution_id()).build();
    for mode in QuotaMode::ALL {
        // When: an administrator retries it, and its affordances are listed
        let (commanded, afforded) =
            command_and_affordance(&predecessor, ParentContext::Root, blocked_in(mode));
        // Then: both refuse with quota_exhausted and the instant the block ends
        assert_eq!(commanded, Err(quota_refusal()), "{mode:?}");
        assert_eq!(
            afforded,
            Availability::Blocked {
                reason_code: "quota_exhausted".to_owned(),
                params: json!({ "blockedUntil": blocked_until() }),
            },
            "{mode:?}"
        );
    }
}

#[test]
fn a_failed_child_is_retried_in_stop_new_top_jobs_and_refused_in_the_stricter_modes() {
    // Given: a FAILED child under a parent that still runs
    let parent = JobBuilder::new()
        .with_run(RunBuilder::new(1).started(ts(5)).build())
        .build();
    let child = failed_predecessor(resolution_id())
        .with_parent(parent.id())
        .build();
    let under = ParentContext::Loaded(&parent);
    // When: its user is blocked in STOP_NEW_TOP_JOBS
    let (commanded, afforded) =
        command_and_affordance(&child, under, blocked_in(QuotaMode::StopNewTopJobs));
    // Then: the retry starts and is afforded
    assert!(matches!(commanded, Ok(ManualRetryOutcome::Started(_))));
    assert_eq!(afforded, Availability::Available);
    // When: in STOP_NEW_JOBS and STOP_AND_CANCEL
    for mode in [QuotaMode::StopNewJobs, QuotaMode::StopAndCancel] {
        let (commanded, afforded) = command_and_affordance(&child, under, blocked_in(mode));
        // Then: both refuse it for quota
        assert_eq!(commanded, Err(quota_refusal()), "{mode:?}");
        assert_eq!(afforded.reason_code(), Some("quota_exhausted"), "{mode:?}");
    }
}

#[test]
fn every_other_refusal_of_a_retry_is_named_before_quota() {
    // Given: a FAILED Job already retried by hand, its user blocked
    let successor = job_id();
    let retried = failed_predecessor(resolution_id())
        .manually_retried_by(successor, false)
        .build();
    let blocked = blocked_in(QuotaMode::StopNewJobs);
    // When: its affordances are listed and the guard is asked
    let afforded = retried
        .can_manual_retry(ParentContext::Root, blocked)
        .unwrap();
    let guarded = retried.guard_manual_retry(ParentContext::Root, blocked);
    // Then: both name the retry already started, not quota
    assert_eq!(afforded.reason_code(), Some("manual_retry_already_started"));
    assert!(matches!(
        guarded,
        Err(JobsError::ManualRetryAlreadyStarted { .. })
    ));
}

#[test]
fn a_redelivered_retry_is_absorbed_even_after_its_user_became_blocked() {
    // Given: a retry already started, then the user blocked
    let resolution = resolution_id();
    let first = command(resolution);
    let predecessor = failed_predecessor(resolution)
        .with_manual_retry(crate::domain::job::parts::ManualRetryRecord::new(
            first.manual_retry_id,
            resolution,
            first.successor_job_id,
            user(),
            ts(60),
            false,
        ))
        .build();
    // When: the same retry is delivered again
    let outcome = manual_retry(
        &predecessor,
        ParentContext::Root,
        first,
        blocked_in(QuotaMode::StopNewJobs),
    );
    // Then: it gets the outcome of the first, not a quota refusal
    assert_eq!(outcome, Ok(ManualRetryOutcome::AlreadyStarted));
}
