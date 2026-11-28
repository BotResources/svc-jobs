//! The creation of a Job for a blocked user, decided on the fact the use case
//! read: where quota refuses a new Job for that user, now.

use super::*;
use crate::domain::quota::QuotaMode;
use crate::fixtures::{blocked_in, blocked_until};

fn create(
    command: CreateJob,
    existing: Option<&Job>,
    parent: Option<&Job>,
    mode: QuotaMode,
) -> Result<CreateOutcome, JobsError> {
    create_job(
        command,
        existing,
        parent,
        None,
        &ServiceLimits::default(),
        blocked_in(mode),
    )
}

#[test]
fn a_new_top_job_of_a_blocked_user_is_refused_in_every_mode() {
    for mode in QuotaMode::ALL {
        // Given: a new Job with no parent, its user blocked
        // When: it is created
        let result = create(command(), None, None, mode);
        // Then: it is refused with quota_exhausted and the instant the block ends
        assert_eq!(
            result,
            Err(JobsError::QuotaExhausted {
                blocked_until: blocked_until()
            }),
            "{mode:?}"
        );
    }
}

#[test]
fn a_child_of_a_blocked_user_is_accepted_in_stop_new_top_jobs_only() {
    // Given: a live parent and a child Job declared below it
    let parent = JobBuilder::new()
        .with_run(RunBuilder::new(1).build())
        .build();
    let child = || CreateJob {
        parent_job_id: Some(parent.id()),
        ..command()
    };
    // When: its user is blocked in the default mode
    // Then: the child is queued
    assert!(matches!(
        create(child(), None, Some(&parent), QuotaMode::StopNewTopJobs),
        Ok(CreateOutcome::Queued(_))
    ));
    // When: in the stricter modes
    for mode in [QuotaMode::StopNewJobs, QuotaMode::StopAndCancel] {
        // Then: it is refused for quota
        assert!(
            matches!(
                create(child(), None, Some(&parent), mode),
                Err(JobsError::QuotaExhausted { .. })
            ),
            "{mode:?}"
        );
    }
}

#[test]
fn a_blocked_user_s_child_is_refused_for_quota_even_below_a_parent_that_ended() {
    // Given: a parent that quota already cancelled
    let parent = JobBuilder::new()
        .with_resolution(JobResolution::cancelled(resolution_id(), ts(30)))
        .build();
    let child = CreateJob {
        parent_job_id: Some(parent.id()),
        ..command()
    };
    // When: a child is declared below it for the blocked user
    let result = create(child, None, Some(&parent), QuotaMode::StopNewJobs);
    // Then: the refusal names quota, not the ended parent
    assert!(
        matches!(result, Err(JobsError::QuotaExhausted { .. })),
        "{result:?}"
    );
}

#[test]
fn a_repeated_creation_is_answered_as_the_first_whatever_quota_says_now() {
    // Given: a Job created before its user became blocked
    let command = command();
    let existing = JobBuilder::new().with_id(command.id).build();
    assert!(command.is_the_same_declaration_as(&existing));
    // When: the same creation is delivered again
    let outcome = create(command, Some(&existing), None, QuotaMode::StopNewJobs);
    // Then: it is absorbed, not refused
    assert_eq!(outcome, Ok(CreateOutcome::AlreadyQueued));
}
