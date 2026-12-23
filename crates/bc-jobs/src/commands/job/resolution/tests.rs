use super::*;
use crate::domain::job::resolution::JobResolution;
use crate::domain::ownership::FinishVerdict;
use crate::domain::requester::Requester;
use crate::fixtures::{JobBuilder, RunBuilder, job_id, resolution_id, ts};

#[test]
fn a_service_finishing_its_job_is_a_path_to_completed() {
    let job = JobBuilder::new()
        .with_run(RunBuilder::new(1).started(ts(5)).completed(ts(20)).build())
        .build();
    let resolution = resolution_id();
    let result = job
        .finish(FinishJob {
            resolution_id: resolution,
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    match result.events.as_slice() {
        [JobEvent::JobCompleted(fact)] => assert_eq!(fact.resolution_id, resolution),
        other => panic!("expected a JobCompleted fact, got {other:?}"),
    }
}

#[test]
fn a_child_job_of_a_service_is_finished_by_a_service() {
    let parent = job_id();
    let job = JobBuilder::new().with_parent(parent).build();
    let result = job.finish(FinishJob {
        resolution_id: resolution_id(),
        requester: ResolutionRequester::Declarant,
    });
    assert!(result.is_ok());
}

#[test]
fn a_service_may_declare_its_job_failed_after_judging_a_report() {
    let job = JobBuilder::new().build();
    let result = job
        .declare_failed(FailJob {
            resolution_id: resolution_id(),
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    match result.events.as_slice() {
        [JobEvent::JobFailed(fact)] => {
            assert_eq!(fact.failure_cause, JobFailureCause::DeclaredByOwner);
            assert_eq!(fact.caused_by_run_id, None);
        }
        other => panic!("expected a JobFailed fact, got {other:?}"),
    }
}

#[test]
fn finishing_a_job_asks_its_started_run_to_stop_and_leaves_it_to_end_by_its_own_fact() {
    let run = RunBuilder::new(1).started(ts(5)).build();
    let job = JobBuilder::new().with_run(run).build();
    let result = job
        .finish(FinishJob {
            resolution_id: resolution_id(),
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    assert!(matches!(
        result.events.as_slice(),
        [
            JobEvent::RunCancellationRequested(_),
            JobEvent::JobCompleted(_)
        ]
    ));
    assert_eq!(
        result.warnings,
        vec![CommandWarning::CancellationIsBestEffort]
    );
}

#[test]
fn the_rule_may_not_declare_a_job_requested_by_a_run_failed() {
    let job = JobBuilder::new()
        .with_requester(Requester::Run(crate::fixtures::run_id()))
        .build();
    let result = job.declare_failed(FailJob {
        resolution_id: resolution_id(),
        requester: ResolutionRequester::Rule(FinishVerdict::granted()),
    });
    assert_eq!(result, Err(JobsError::NotRequester));
}

#[test]
fn declaring_a_job_failed_asks_its_started_run_to_stop_and_leaves_it_to_end_by_its_own_fact() {
    let run = RunBuilder::new(1).started(ts(5)).build();
    let job = JobBuilder::new().with_run(run).build();
    let result = job
        .declare_failed(FailJob {
            resolution_id: resolution_id(),
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    assert!(matches!(
        result.events.as_slice(),
        [
            JobEvent::RunCancellationRequested(_),
            JobEvent::JobFailed(_)
        ]
    ));
}

#[test]
fn failing_a_job_withdraws_the_trigger_of_a_run_no_instance_ever_claimed() {
    let run = RunBuilder::new(1).build();
    let run_id = run.id();
    let job = JobBuilder::new().with_run(run).build();
    let result = job
        .declare_failed(FailJob {
            resolution_id: resolution_id(),
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    match result.events.as_slice() {
        [JobEvent::RunCancelled(cancelled), JobEvent::JobFailed(_)] => {
            assert_eq!(cancelled.run_id, run_id);
        }
        other => panic!("expected a run closure and a failure, got {other:?}"),
    }
    assert!(result.warnings.is_empty());
}

#[test]
fn a_terminal_job_is_never_resolved_a_second_time() {
    let job = JobBuilder::new()
        .with_resolution(JobResolution::completed(resolution_id(), ts(30)))
        .build();
    let result = job.declare_failed(FailJob {
        resolution_id: resolution_id(),
        requester: ResolutionRequester::Declarant,
    });
    assert_eq!(
        result,
        Err(JobsError::JobAlreadyTerminal {
            status: "COMPLETED"
        })
    );
}

#[test]
fn a_redelivered_resolution_command_is_absorbed() {
    let resolution = resolution_id();
    let job = JobBuilder::new()
        .with_resolution(JobResolution::completed(resolution, ts(30)))
        .build();
    let result = job
        .finish(FinishJob {
            resolution_id: resolution,
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    assert!(result.is_empty());
    assert_eq!(
        result.warnings,
        vec![CommandWarning::CommandAlreadyApplied { command: "finish" }]
    );
}

#[test]
fn a_deleted_job_accepts_no_resolution() {
    let job = JobBuilder::new()
        .with_resolution(JobResolution::completed(resolution_id(), ts(30)))
        .deleted(ts(90))
        .build();
    let result = job.finish(FinishJob {
        resolution_id: resolution_id(),
        requester: ResolutionRequester::Declarant,
    });
    assert_eq!(result, Err(JobsError::JobDeleted));
}

#[test]
fn a_fabric_admitted_declarant_may_finish_a_non_terminal_job() {
    let run = RunBuilder::new(1).started(ts(5)).build();
    let job = JobBuilder::new().with_run(run).build();
    let resolution = resolution_id();
    let result = job
        .finish(FinishJob {
            resolution_id: resolution,
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    match result.events.as_slice() {
        [
            JobEvent::RunCancellationRequested(_),
            JobEvent::JobCompleted(fact),
        ] => {
            assert_eq!(fact.job_id, job.id());
            assert_eq!(fact.resolution_id, resolution);
        }
        other => panic!("expected a stop request and JobCompleted, got {other:?}"),
    }
}

#[test]
fn a_fabric_admitted_declarant_may_fail_a_non_terminal_job() {
    let run = RunBuilder::new(1).build();
    let run_id = run.id();
    let job = JobBuilder::new().with_run(run).build();
    let resolution = resolution_id();
    let result = job
        .declare_failed(FailJob {
            resolution_id: resolution,
            requester: ResolutionRequester::Declarant,
        })
        .unwrap();
    match result.events.as_slice() {
        [JobEvent::RunCancelled(cancelled), JobEvent::JobFailed(fact)] => {
            assert_eq!(cancelled.run_id, run_id);
            assert_eq!(fact.job_id, job.id());
            assert_eq!(fact.resolution_id, resolution);
            assert_eq!(fact.failure_cause, JobFailureCause::DeclaredByOwner);
            assert_eq!(fact.caused_by_run_id, None);
        }
        other => panic!("expected trigger withdrawal followed by JobFailed, got {other:?}"),
    }
    assert!(result.warnings.is_empty());
}

#[test]
fn a_fabric_admitted_declarant_cannot_replace_a_terminal_resolution() {
    let job = JobBuilder::new()
        .with_resolution(JobResolution::completed(resolution_id(), ts(30)))
        .build();
    let result = job.declare_failed(FailJob {
        resolution_id: resolution_id(),
        requester: ResolutionRequester::Declarant,
    });
    assert_eq!(
        result,
        Err(JobsError::JobAlreadyTerminal {
            status: "COMPLETED"
        })
    );
}

#[test]
fn a_fabric_admitted_declarant_cannot_resolve_a_deleted_job() {
    let job = JobBuilder::new()
        .with_resolution(JobResolution::completed(resolution_id(), ts(30)))
        .deleted(ts(90))
        .build();
    let result = job.finish(FinishJob {
        resolution_id: resolution_id(),
        requester: ResolutionRequester::Declarant,
    });
    assert_eq!(result, Err(JobsError::JobDeleted));
}
