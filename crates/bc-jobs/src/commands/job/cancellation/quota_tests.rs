use super::*;
use crate::domain::job::resolution::JobResolution;
use crate::domain::quota::StopCause;
use crate::event::job_facts::RunCancellationRequested;
use crate::fixtures::{JobBuilder, RunBuilder, job_id, resolution_id, ts, user};

fn stop_request(result: &JobCommandResult) -> &RunCancellationRequested {
    match result.events.as_slice() {
        [
            JobEvent::RunCancellationRequested(requested),
            JobEvent::RunCancelled(_),
            JobEvent::JobCancelled(_),
        ] => requested,
        other => panic!("expected a stop request and two cancellations, got {other:?}"),
    }
}

fn running_job() -> Job {
    running_job_for(user())
}

fn running_job_for(runs_for: KnownUser) -> Job {
    JobBuilder::new()
        .with_run(RunBuilder::new(1).started(ts(5)).build())
        .with_triggered_by(runs_for)
        .build()
}

#[test]
fn a_quota_cancel_asks_the_run_to_stop_for_quota_exhausted() {
    // Given: a Job whose Run is started
    let job = running_job();
    // When: quota enforcement cancels it
    let result = job
        .cancel(CancelJob {
            resolution_id: resolution_id(),
            requester: CancelRequester::Quota,
        })
        .unwrap();
    // Then: the stop request carries the quota cause, and the quota reason
    let requested = stop_request(&result);
    assert_eq!(requested.cause, Some(StopCause::QuotaExhausted));
    assert_eq!(requested.reason_code.as_str(), "quota_exhausted");
    assert_eq!(requested.requested_by, None);
    match result.events.last() {
        Some(JobEvent::JobCancelled(fact)) => assert_eq!(fact.originating_job_id, None),
        other => panic!("expected the cancel of the Job, got {other:?}"),
    }
}

#[test]
fn the_cascade_of_a_quota_cancel_keeps_the_cause_and_names_its_origin() {
    // Given: a running child below a Job that quota cancels
    let origin = job_id();
    let child = running_job();
    // When: the cascade reaches the child
    let requester = CancelRequester::Quota.cascading_from(origin);
    let result = child
        .cancel(CancelJob {
            resolution_id: resolution_id(),
            requester,
        })
        .unwrap();
    // Then: its Run is asked to stop for quota too, and the origin is recorded
    let requested = stop_request(&result);
    assert_eq!(requested.cause, Some(StopCause::QuotaExhausted));
    assert_eq!(requested.reason_code.as_str(), "quota_exhausted");
    assert_eq!(requested.originating_job_id, Some(origin));
}

#[test]
fn every_other_cancel_and_its_cascade_carry_no_cause() {
    // Given: every requester that is not quota, the user being the one the Jobs run for
    let alice = user();
    let others = [
        CancelRequester::Administrator(user()),
        CancelRequester::User(alice.clone()),
        CancelRequester::Declarant,
        CancelRequester::Cascade {
            originating_job_id: job_id(),
            cause: None,
        },
    ];
    for requester in others {
        // When: it cancels running work, and its cascade reaches a child
        let job = running_job_for(alice.clone());
        let direct = job
            .cancel(CancelJob {
                resolution_id: resolution_id(),
                requester: requester.clone(),
            })
            .unwrap();
        let cascaded = running_job_for(alice.clone())
            .cancel(CancelJob {
                resolution_id: resolution_id(),
                requester: requester.cascading_from(job.id()),
            })
            .unwrap();
        // Then: both stop requests say only that the Job was cancelled
        for result in [&direct, &cascaded] {
            let requested = stop_request(result);
            assert_eq!(
                requested.reason_code.as_str(),
                "job_cancelled",
                "{requester:?}"
            );
            assert_eq!(requested.cause, None, "{requester:?}");
        }
    }
}

#[test]
fn a_quota_cancel_reaching_a_terminal_job_is_refused_and_changes_nothing() {
    // Given: a Job that already completed, and one that already failed
    for resolution in [
        JobResolution::completed(resolution_id(), ts(30)),
        JobResolution::cancelled(resolution_id(), ts(30)),
    ] {
        let job = JobBuilder::new().with_resolution(resolution).build();
        // When: quota enforcement reaches it, as another pod or the end of its Run did first
        let result = job.cancel(CancelJob {
            resolution_id: resolution_id(),
            requester: CancelRequester::Quota,
        });
        // Then: it is refused as terminal, so the cancel use case removes nothing of it
        assert!(
            matches!(result, Err(JobsError::JobAlreadyTerminal { .. })),
            "{result:?}"
        );
    }
}

#[test]
fn a_stop_request_written_before_the_cause_existed_reads_with_no_cause() {
    // Given: the payload of a stop request stored by Jobs 0.9
    let stored = serde_json::json!({
        "job_id": job_id().as_uuid(),
        "run_id": crate::fixtures::run_id().as_uuid(),
        "reason_code": "job_cancelled",
        "requested_by": null,
        "originating_job_id": null,
    });
    // When: it is read back
    let fact: RunCancellationRequested = serde_json::from_value(stored).unwrap();
    // Then: it carries no cause, and a fact with no cause writes none
    assert_eq!(fact.cause, None);
    let written = serde_json::to_value(&fact).unwrap();
    assert!(written.get("cause").is_none(), "{written}");
}

#[test]
fn the_quota_cause_is_written_with_its_stable_word() {
    let fact = stop_request(
        &running_job()
            .cancel(CancelJob {
                resolution_id: resolution_id(),
                requester: CancelRequester::Quota,
            })
            .unwrap(),
    )
    .clone();
    let written = serde_json::to_value(&fact).unwrap();
    assert_eq!(written["cause"], "QUOTA_EXHAUSTED");
    let read: RunCancellationRequested = serde_json::from_value(written).unwrap();
    assert_eq!(read, fact);
}
