mod support;

use br_core_auth::Passport;
use br_test_harness::PassportBuilder;
use serde_json::{Value, json};
use support::events::EventLog;
use support::fixture::{JobsFixture, runner_access};
use support::gesture::{self, Work};
use support::lineage::{live_runner, started_with_agent};
use support::producer::{JobDeclaration, Producer};
use support::restart::retry_manually;
use support::{LONG, signed, wire};
use uuid::Uuid;

fn service(account_id: Uuid) -> Passport {
    PassportBuilder::new()
        .user_id(account_id)
        .claim("scopes", vec!["jobs:runner"])
        .build_service()
}

fn kept_body(declaration: &JobDeclaration) -> Value {
    let mut body = declaration.payload("projects");
    body["payload"] = json!({ "form": "KEPT" });
    body
}

async fn upload(
    fixture: &JobsFixture,
    passport: &Passport,
    job: Uuid,
    message: &str,
    work: Option<&Work>,
) -> Value {
    gesture::upload_payload(&fixture.gql(), passport, job, message, work).await
}

async fn fetched_message(fixture: &JobsFixture, work: &Work) -> Value {
    let fetched = gesture::payload(&fixture.gql(), &runner_access(), work).await;
    gesture::field(&fetched, "jobsPayload")["content"]["message"].clone()
}

#[tokio::test]
async fn a_payload_a_service_uploaded_serves_the_creation_any_service_command_makes() {
    let fixture = JobsFixture::start().await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = live_runner(&fixture, "any-service").await;
    let declaration = JobDeclaration::new(&x.runner_type);
    let job = declaration.job_id;
    let stored = upload(&fixture, &service(Uuid::now_v7()), job, "the brief", None).await;
    gesture::accepted(&stored, "jobsUploadPayload");

    signed::create(&producer, signed::person(), kept_body(&declaration)).await;

    let (trigger, _) = started_with_agent(&fixture, &mut x).await;
    assert_eq!(
        fetched_message(&fixture, &Work::of(&x, &trigger)).await,
        "the brief"
    );

    let other = service(Uuid::now_v7());
    let again = upload(&fixture, &other, job, "the brief", None).await;
    gesture::accepted(&again, "jobsUploadPayload");
    let changed = upload(&fixture, &other, job, "another brief", None).await;
    assert_eq!(
        gesture::refusal(&changed, "jobsUploadPayload"),
        "payload_already_uploaded"
    );
    let by_a_run = upload(
        &fixture,
        &runner_access(),
        job,
        "the brief",
        Some(&Work::of(&x, &trigger)),
    )
    .await;
    assert_eq!(
        gesture::refusal(&by_a_run, "jobsUploadPayload"),
        "job_exists_not_yours"
    );
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_run_and_a_service_never_use_the_payload_of_each_other() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let (mut x, mut y) = (
        live_runner(&fixture, "mixed-caller").await,
        live_runner(&fixture, "mixed-called").await,
    );
    let root = JobDeclaration::new(&x.runner_type);
    producer.declare(&root).await;
    let (trigger, _) = started_with_agent(&fixture, &mut x).await;
    let caller = Work::of(&x, &trigger);
    let sender = service(producer.account_id);
    let child_of_the_run = |job: Uuid| {
        json!({
            "job_id": job.to_string(),
            "runner_type": y.runner_type,
            "producer": "projects",
            "parent_job_id": root.job_id.to_string(),
            "mode": "SYNC",
            "payload": { "form": "KEPT" },
            "acting_run_id": caller.run_id.to_string(),
            "acting_instance_key": caller.instance_key,
        })
    };

    let of_a_service = Uuid::now_v7();
    let stored = upload(&fixture, &sender, of_a_service, "a brief", None).await;
    gesture::accepted(&stored, "jobsUploadPayload");
    producer
        .declare_payload(child_of_the_run(of_a_service))
        .await;
    let refused = answers
        .expect_one(wire::FACT_CREATION_REJECTED, of_a_service, LONG)
        .await;
    assert_eq!(
        refused.payload()["reason_code"],
        "payload_uploader_mismatch"
    );

    let of_a_run = JobDeclaration::new(&y.runner_type);
    let stored = upload(
        &fixture,
        &runner_access(),
        of_a_run.job_id,
        "a brief",
        Some(&caller),
    )
    .await;
    gesture::accepted(&stored, "jobsUploadPayload");
    producer.declare_payload(kept_body(&of_a_run)).await;
    let refused = answers
        .expect_one(wire::FACT_CREATION_REJECTED, of_a_run.job_id, LONG)
        .await;
    assert_eq!(
        refused.payload()["reason_code"],
        "payload_uploader_mismatch"
    );

    let requested_by_the_run = Uuid::now_v7();
    let stored = upload(
        &fixture,
        &runner_access(),
        requested_by_the_run,
        "a brief",
        Some(&caller),
    )
    .await;
    gesture::accepted(&stored, "jobsUploadPayload");
    producer
        .declare_payload(child_of_the_run(requested_by_the_run))
        .await;
    y.next_trigger(LONG).await;
    let by_a_service = upload(&fixture, &sender, requested_by_the_run, "a brief", None).await;
    assert_eq!(
        gesture::refusal(&by_a_service, "jobsUploadPayload"),
        "job_exists_not_yours"
    );
    answers.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn an_upload_never_changes_the_payload_a_manual_retry_inherits() {
    let fixture = JobsFixture::start().await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = live_runner(&fixture, "inherited-payload").await;
    let sender = service(producer.account_id);
    let declaration = JobDeclaration::new(&x.runner_type).with_max_attempts(1);
    let stored = upload(&fixture, &sender, declaration.job_id, "the brief", None).await;
    gesture::accepted(&stored, "jobsUploadPayload");
    producer.declare_payload(kept_body(&declaration)).await;
    let (first, _) = started_with_agent(&fixture, &mut x).await;
    x.fail_run(&first, "PERMANENT", "provider_refused", None)
        .await;
    let successor = retry_manually(&fixture, declaration.job_id).await;
    let (retried, _) = started_with_agent(&fixture, &mut x).await;

    let changed = upload(&fixture, &sender, successor, "another brief", None).await;

    assert_eq!(
        gesture::refusal(&changed, "jobsUploadPayload"),
        "payload_already_uploaded"
    );
    assert_eq!(
        fetched_message(&fixture, &Work::of(&x, &retried)).await,
        "the brief"
    );
    fixture.shutdown().await;
}
