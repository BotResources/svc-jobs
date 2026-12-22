mod support;

use br_test_harness::GraphqlClient;
use reqwest::StatusCode;
use serde_json::{Value, json};
use support::events::EventLog;
use support::fixture::JobsFixture;
use support::producer::{JobDeclaration, Producer};
use support::{LONG, QUIET, gql, wire};
use uuid::Uuid;

const DISCARDED_TOTAL: &str = "jobs_commands_discarded_total";

/// A producer that copies a process's binary output into the text it sends puts U+0000 in it.
/// PostgreSQL holds no such character in a `text` value nor in a `jsonb` string.
const WITH_NUL: &str = "the agent stopped\u{0} on binary output";
const WITHOUT_NUL: &str = "the agent stopped on binary output";

fn note_of(event: &support::events::ObservedEvent) -> Value {
    event.payload()["note"].clone()
}

#[tokio::test]
async fn a_fail_whose_note_holds_a_nul_fails_the_job_and_the_note_reaches_the_owner_without_it() {
    // Given: three pending Jobs of one producer, watched by its event log, one per contract
    // version of the fail command
    let fixture = JobsFixture::start().await;
    let client = fixture.gql();
    let events = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("nul-note");
    let (v1, v2, v3) = (
        JobDeclaration::new(&runner_type),
        JobDeclaration::new(&runner_type),
        JobDeclaration::new(&runner_type),
    );
    for declaration in [&v1, &v2, &v3] {
        producer.declare(declaration).await;
        events
            .expect_exactly(wire::FACT_QUEUED, declaration.job_id, 1, LONG)
            .await;
    }

    // When: the producer fails each Job with a note holding a NUL, and repeats the v3 command
    // under its command id, its note holding a NUL again
    producer.fail(v1.job_id, Some(WITH_NUL)).await;
    producer.fail_v2(v2.job_id, Some(WITH_NUL)).await;
    let command = Uuid::now_v7();
    let v3_body = json!({ "job_id": v3.job_id.to_string(), "note": WITH_NUL });
    producer
        .send_v3_as(command, Uuid::now_v7(), wire::VERB_FAIL, v3_body.clone())
        .await;
    events
        .expect_exactly(wire::FACT_FAILED, v3.job_id, 1, LONG)
        .await;
    producer
        .send_v3_as(command, Uuid::now_v7(), wire::VERB_FAIL, v3_body)
        .await;

    // Then: the fail command is not lost — every Job fails as its producer declared, and the
    // note reaches the owner with the NUL removed and every other character kept
    for job_id in [v1.job_id, v2.job_id] {
        let failed = events
            .expect_exactly(wire::FACT_FAILED, job_id, 1, LONG)
            .await;
        assert_eq!(note_of(&failed[0]), json!(WITHOUT_NUL));
        assert_eq!(
            failed[0].payload()["failure_cause"],
            json!("DECLARED_BY_OWNER")
        );
    }
    // Then: the repeat gets the failure again, its own note cleaned the same way
    let failed = events
        .expect_exactly(wire::FACT_FAILED, v3.job_id, 2, LONG)
        .await;
    for event in &failed {
        assert_eq!(note_of(event), json!(WITHOUT_NUL));
    }
    events
        .expect_none(wire::FACT_COMMAND_REJECTED, v3.job_id, QUIET)
        .await;
    for job_id in [v1.job_id, v2.job_id, v3.job_id] {
        assert_eq!(
            gql::status_of(&client, fixture.admin(), job_id).await,
            "FAILED"
        );
    }

    // Then: no command was discarded on the way
    assert_eq!(discarded_commands(&client).await, every_verb_at(0.0));
    events.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_creation_holding_a_value_the_store_cannot_hold_is_rejected_as_a_malformed_payload() {
    // Given: a producer watched by its event log
    let fixture = JobsFixture::start().await;
    let client = fixture.gql();
    let events = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("nul-creation");

    // When: it asks for a Job whose configuration holds a NUL, and for another whose inline
    // payload does — the producer's own data, which Jobs does not rewrite
    let in_config = JobDeclaration::new(&runner_type)
        .with_config(json!({ "prompt": WITH_NUL }))
        .with_max_attempts(1);
    producer.declare(&in_config).await;
    let in_payload = JobDeclaration::new(&runner_type).with_max_attempts(1);
    let mut body = in_payload.payload("projects");
    body["payload"] = json!({ "form": "INLINE", "message": WITH_NUL });
    producer.declare_payload(body).await;

    // Then: each creation gets a definite outcome — rejected under the published
    // `malformed_payload` reason, naming the Job — and no Job exists for either
    for job_id in [in_config.job_id, in_payload.job_id] {
        let rejected = events
            .expect_one(wire::FACT_CREATION_REJECTED, job_id, LONG)
            .await;
        let payload = rejected.payload();
        assert_eq!(
            payload["reason_code"],
            json!("malformed_payload"),
            "{payload}"
        );
        assert_eq!(
            payload["params"]["jobId"],
            json!(job_id.to_string()),
            "{payload}"
        );
        events.expect_none(wire::FACT_QUEUED, job_id, QUIET).await;
        let response = gql::job_response(&client, fixture.admin(), job_id).await;
        assert!(
            response["data"]["jobsJob"].is_null(),
            "a refused creation leaves no Job behind: {response}"
        );
    }

    // Then: both were answered, so none was discarded — and every verb has its series from
    // boot, so an alert on it is live before it first fires
    assert_eq!(discarded_commands(&client).await, every_verb_at(0.0));
    events.stop().await;
    fixture.shutdown().await;
}

fn every_verb_at(value: f64) -> Vec<(String, f64)> {
    ["cancel", "create", "fail", "finish"]
        .iter()
        .map(|verb| ((*verb).to_owned(), value))
        .collect()
}

async fn discarded_commands(gql: &GraphqlClient) -> Vec<(String, f64)> {
    let (status, body) = gql.get_raw("/metrics").await;
    assert_eq!(status, StatusCode::OK, "/metrics must answer");
    let mut series: Vec<(String, f64)> = body
        .lines()
        .filter(|line| line.starts_with(&format!("{DISCARDED_TOTAL}{{")))
        .map(|line| {
            let verb = line
                .split("verb=\"")
                .nth(1)
                .and_then(|rest| rest.split('"').next())
                .unwrap_or_else(|| panic!("a discarded-command series names its verb: {line}"))
                .to_owned();
            let value = line
                .rsplit(' ')
                .next()
                .and_then(|value| value.parse::<f64>().ok())
                .unwrap_or_else(|| panic!("a counter line ends in its value: {line}"));
            (verb, value)
        })
        .collect();
    series.sort_by(|left, right| left.0.cmp(&right.0));
    series
}
