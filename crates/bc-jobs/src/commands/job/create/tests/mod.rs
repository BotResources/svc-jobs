use super::*;
use crate::domain::job::resolution::JobResolution;
use crate::domain::requester::Requester;
use crate::fixtures::{
    JobBuilder, RunBuilder, job_id, producer, resolution_id, runner_type, service_passport,
    source_entity_id, ts, user, user_passport,
};
use serde_json::json;

mod context;
mod guards;
mod parenting;
mod passport;
mod priority;
mod quota;
mod repeat;
mod skeleton;

fn config() -> RunnerConfig {
    RunnerConfig::new(json!({ "prompt": "summarise", "temperature": 0.2 })).unwrap()
}

fn command() -> CreateJob {
    CreateJob {
        id: job_id(),
        runner_type: runner_type(),
        producer: producer(),
        config: None,
        parent_job_id: None,
        triggered_by: None,
        source_entity_id: None,
        max_attempts: None,
        requested_priority: Priority::DEFAULT,
        initial_job_id: None,
        requester: Requester::Service(None),
        passport: Some(service_passport()),
        context: None,
        payload: None,
        call: None,
    }
}

fn queued(outcome: CreateOutcome) -> JobQueued {
    match outcome {
        CreateOutcome::Queued(result) => match result.events.into_iter().next() {
            Some(JobEvent::JobQueued(fact)) => *fact,
            other => panic!("expected a JobQueued fact, got {other:?}"),
        },
        CreateOutcome::AlreadyQueued => panic!("expected the job to be queued"),
    }
}

#[test]
fn a_declared_job_is_queued_under_the_id_its_producer_minted() {
    let command = command();
    let id = command.id;
    let outcome = create_job(
        command,
        None,
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
    .unwrap();
    let fact = queued(outcome);
    assert_eq!(fact.job_id, id);
    assert_eq!(fact.runner_type, runner_type());
    assert_eq!(fact.producer, producer());
    assert_eq!(fact.parent_job_id, None);
}

#[test]
fn the_queued_fact_carries_the_user_the_work_runs_for() {
    let known = user();
    let command = CreateJob {
        triggered_by: Some(known.clone()),
        passport: Some(user_passport(&known)),
        ..command()
    };
    let outcome = create_job(
        command,
        None,
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
    .unwrap();
    assert_eq!(queued(outcome).triggered_by, Some(known));
}

#[test]
fn an_identical_redelivery_of_a_creation_is_absorbed() {
    let command = command();
    let existing = JobBuilder::new().with_id(command.id).build();
    let outcome = create_job(
        command,
        Some(&existing),
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
    .unwrap();
    assert_eq!(outcome, CreateOutcome::AlreadyQueued);
}

#[test]
fn reusing_a_known_id_with_different_input_is_rejected() {
    let existing = JobBuilder::new().build();
    let conflicting = CreateJob {
        id: existing.id(),
        max_attempts: Some(MaxAttempts::new(2).unwrap()),
        ..command()
    };
    let result = create_job(
        conflicting,
        Some(&existing),
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    );
    assert_eq!(
        result,
        Err(JobsError::JobIdConflict {
            job_id: existing.id().as_uuid()
        })
    );
}

#[test]
fn a_creation_carrying_a_source_reference_queues_the_job_for_that_source() {
    // Given: a creation that names the entity of its producer it works for
    let entity = source_entity_id();
    let command = CreateJob {
        source_entity_id: Some(entity),
        ..command()
    };
    // When: it is judged, with no other Job of that source in sight
    let outcome = create_job(
        command,
        None,
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
    .unwrap();
    // Then: the Job is queued and carries its source reference; whether other
    // Jobs of that source are live is no input of the decision
    let fact = queued(outcome);
    assert_eq!(fact.source.map(|source| source.entity_id()), Some(entity));
}

#[test]
fn a_budget_above_the_service_ceiling_is_rejected() {
    let command = CreateJob {
        max_attempts: Some(MaxAttempts::new(99).unwrap()),
        ..command()
    };
    let result = create_job(
        command,
        None,
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    );
    assert_eq!(
        result,
        Err(JobsError::MaxAttemptsAboveCeiling {
            requested: 99,
            ceiling: 10
        })
    );
}

#[test]
fn the_queued_fact_carries_the_runner_configuration_the_producer_declared() {
    let command = CreateJob {
        config: Some(config()),
        ..command()
    };
    let outcome = create_job(
        command,
        None,
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
    .unwrap();
    assert_eq!(queued(outcome).config, Some(config()));
}

#[test]
fn an_identical_redelivery_of_a_creation_carrying_a_configuration_is_absorbed() {
    let command = CreateJob {
        config: Some(config()),
        ..command()
    };
    let existing = JobBuilder::new()
        .with_id(command.id)
        .with_config(config())
        .build();
    let outcome = create_job(
        command,
        Some(&existing),
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
    .unwrap();
    assert_eq!(outcome, CreateOutcome::AlreadyQueued);
}

#[test]
fn a_root_job_is_owned_by_the_producer_that_declared_it() {
    let command = command();
    let outcome = create_job(
        command,
        None,
        None,
        None,
        &ServiceLimits::default(),
        crate::domain::quota::RefusedPlaces::NONE,
    )
    .unwrap();
    assert_eq!(queued(outcome).owner, JobOwner::Producer(producer()));
}
