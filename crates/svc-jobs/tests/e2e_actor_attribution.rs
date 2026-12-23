mod support;

use br_core_integration::Actor;
use serde_json::json;
use support::events::EventLog;
use support::fixture::JobsFixture;
use support::producer::{JobDeclaration, Producer};
use support::repeat_scene::{Scene, payload};
use support::{LONG, QUIET, db, gql, signed, wire};
use uuid::Uuid;

async fn each_resolution_is_accepted_whoever_signs_it(version: u8) {
    let fixture = JobsFixture::start().await;
    let events = EventLog::open(fixture.fabric()).await;
    let client = fixture.gql();
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("whoever_signs");
    let creator = signed::person();

    for signer in [signed::person(), signed::service_account()] {
        let resolutions = [
            (wire::VERB_FINISH, wire::FACT_COMPLETED, "COMPLETED"),
            (wire::VERB_FAIL, wire::FACT_FAILED, "FAILED"),
            (wire::VERB_CANCEL, wire::FACT_CANCELLED, "CANCELLED"),
        ];
        for (verb, fact, status) in resolutions {
            let job = signed::declare(&producer, creator, &runner_type).await;
            events.expect_one(wire::FACT_QUEUED, job, LONG).await;

            signed::resolve(&producer, signer, version, verb, job).await;

            let resolved = events.expect_one(fact, job, LONG).await;
            assert_eq!(
                resolved.envelope["metadata"]["actor_id"],
                json!(signer.id().to_string()),
                "the actor of the command is kept as attribution",
            );
            assert_eq!(gql::status_of(&client, fixture.admin(), job).await, status);
        }
    }
    events.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_job_of_a_service_is_resolved_in_version_1_by_any_person_or_service_account() {
    each_resolution_is_accepted_whoever_signs_it(wire::CONTRACT_V1).await;
}

#[tokio::test]
async fn a_job_of_a_service_is_resolved_in_version_2_by_any_person_or_service_account() {
    each_resolution_is_accepted_whoever_signs_it(wire::CONTRACT_V2).await;
}

#[tokio::test]
async fn a_job_of_a_service_is_resolved_in_version_3_by_any_person_or_service_account() {
    each_resolution_is_accepted_whoever_signs_it(wire::CONTRACT_V3).await;
}

#[tokio::test]
async fn a_stored_job_with_no_recorded_actor_is_resolved_by_any_service_command() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let durable = db::Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("stored_without_actor");
    let stored_requesters = [None, Some(json!({ "Service": null }))];

    for stored in stored_requesters {
        let job = signed::declare(&producer, signed::person(), &runner_type).await;
        answers.expect_one(wire::FACT_QUEUED, job, LONG).await;
        sqlx::query("UPDATE jobs SET requester = $2 WHERE id = $1")
            .bind(job)
            .bind(stored)
            .execute(durable.pool())
            .await
            .expect("the stored Requester is rewritten to an older shape");

        signed::resolve(
            &producer,
            signed::service_account(),
            wire::CONTRACT_V3,
            wire::VERB_FINISH,
            job,
        )
        .await;

        answers.expect_one(wire::FACT_COMPLETED, job, LONG).await;
    }
    durable.close().await;
    answers.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_creation_sent_again_under_another_actor_is_absorbed() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let declaration = JobDeclaration::new(&wire::unique_runner_type("declared_again"));
    let job: Uuid = declaration.job_id;
    let actors: [Actor; 2] = [signed::person(), signed::service_account()];

    signed::create(&producer, actors[0], declaration.payload("projects")).await;
    answers.expect_one(wire::FACT_QUEUED, job, LONG).await;
    signed::create(&producer, actors[1], declaration.payload("projects")).await;

    answers
        .expect_exactly(wire::FACT_QUEUED, job, 2, LONG)
        .await;
    answers
        .expect_none(wire::FACT_CREATION_REJECTED, job, QUIET)
        .await;
    answers.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn any_service_repeating_the_command_of_a_service_job_gets_the_first_outcome_again() {
    let scene = Scene::start().await;
    let first = scene.producer("projects");
    let other = scene.producer("billing");
    let job = scene.declared_by(&first).await;
    let command = Uuid::now_v7();

    first
        .send_v3_as(command, Uuid::now_v7(), wire::VERB_FINISH, payload(job))
        .await;
    scene
        .current
        .expect_exactly(wire::FACT_COMPLETED, job, 1, LONG)
        .await;
    other
        .send_v3_as(command, Uuid::now_v7(), wire::VERB_FINISH, payload(job))
        .await;

    scene
        .current
        .expect_exactly(wire::FACT_COMPLETED, job, 2, LONG)
        .await;
    scene
        .current
        .expect_none(wire::FACT_COMMAND_REJECTED, job, QUIET)
        .await;
    scene.stop().await;
}
