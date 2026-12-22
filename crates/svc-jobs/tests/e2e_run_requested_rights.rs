mod support;

use br_core_integration::Actor;
use serde_json::json;
use support::events::EventLog;
use support::fixture::JobsFixture;
use support::gesture::Work;
use support::lineage::{act, live_runner, started_with_agent};
use support::producer::{JobDeclaration, Producer};
use support::{LONG, QUIET, gql, signed, wire};
use uuid::Uuid;

async fn requested_by_a_run(
    producer: &Producer<'_>,
    creator: Actor,
    caller: &Work,
    parent: Uuid,
    runner_type: &str,
) -> Uuid {
    let job = Uuid::now_v7();
    signed::create(
        producer,
        creator,
        json!({
            "job_id": job.to_string(),
            "runner_type": runner_type,
            "producer": "projects",
            "parent_job_id": parent.to_string(),
            "mode": "SYNC",
            "acting_run_id": caller.run_id.to_string(),
            "acting_instance_key": caller.instance_key,
        }),
    )
    .await;
    job
}

#[tokio::test]
async fn a_job_of_a_run_takes_no_resolution_from_a_service_nor_from_a_third_runner() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let client = fixture.gql();
    let producer = Producer::new(fixture.fabric(), "projects");
    let (mut x, mut y, mut z) = (
        live_runner(&fixture, "run-requested-x").await,
        live_runner(&fixture, "run-requested-y").await,
        live_runner(&fixture, "run-requested-z").await,
    );
    let root = JobDeclaration::new(&x.runner_type);
    producer.declare(&root).await;
    let (x_trigger, _) = started_with_agent(&fixture, &mut x).await;
    let caller = Work::of(&x, &x_trigger);
    let other_root = JobDeclaration::new(&z.runner_type);
    producer.declare(&other_root).await;
    let (z_trigger, _) = started_with_agent(&fixture, &mut z).await;
    let third = Work::of(&z, &z_trigger);
    let creator = signed::service_account();
    let job = requested_by_a_run(&producer, creator, &caller, root.job_id, &y.runner_type).await;
    let y_trigger = y.next_trigger(LONG).await;
    y.start_applied(&fixture, &y_trigger).await;

    let verbs = [wire::VERB_FINISH, wire::VERB_FAIL, wire::VERB_CANCEL];
    for actor in [creator, signed::person(), signed::service_account()] {
        for version in [wire::CONTRACT_V1, wire::CONTRACT_V2, wire::CONTRACT_V3] {
            for verb in verbs {
                signed::resolve(&producer, actor, version, verb, job).await;
            }
        }
    }
    for verb in verbs {
        act(&fixture, verb, job, &third).await;
    }

    let mut reasons: Vec<String> = answers
        .expect_exactly(wire::FACT_COMMAND_REJECTED, job, 12, LONG)
        .await
        .iter()
        .map(|refusal| {
            refusal.payload()["reason_code"]
                .as_str()
                .unwrap_or_default()
                .to_owned()
        })
        .collect();
    reasons.sort();
    let mut expected = vec!["not_requester".to_owned(); 11];
    expected.push("runner_not_working_the_job".to_owned());
    assert_eq!(reasons, expected);
    for fact in [
        wire::FACT_COMPLETED,
        wire::FACT_FAILED,
        wire::FACT_CANCELLED,
    ] {
        answers.expect_none(fact, job, QUIET).await;
    }
    assert_eq!(
        gql::status_of(&client, fixture.admin(), job).await,
        "IN_PROGRESS"
    );

    act(&fixture, wire::VERB_FINISH, job, &caller).await;
    gql::wait_for_status(&client, fixture.admin(), job, "COMPLETED", LONG).await;
    answers.stop().await;
    fixture.shutdown().await;
}
