mod support;

use br_test_harness::GraphqlClient;
use reqwest::StatusCode;
use serde_json::{Value, json};
use support::call_notices::{Caller, caller, wait_for_job_notice};
use support::events::{EventLog, ObservedEvent};
use support::fixture::JobsFixture;
use support::producer::{JobDeclaration, Producer};
use support::{LONG, QUIET, gql, runner, wire};
use uuid::Uuid;

const DISCARDED_TOTAL: &str = "jobs_commands_discarded_total";

/// A producer that copies a process's binary output into the text it sends puts U+0000 in it.
/// PostgreSQL holds no such character in a `text` value nor in a `jsonb` string.
const WITH_NUL: &str = "the agent stopped\u{0} on binary output";
const WITHOUT_NUL: &str = "the agent stopped on binary output";

fn note_of(event: &ObservedEvent) -> Value {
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

#[tokio::test]
async fn a_creation_refused_for_a_key_holding_a_nul_is_rejected_and_names_the_key_marked() {
    // Given: a producer watched by its event log
    let fixture = JobsFixture::start().await;
    let client = fixture.gql();
    let events = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("nul-key");

    // When: it asks for a Job whose runner type holds a NUL, one whose producer does, one whose
    // source does, and one refused for another reason while its source holds a NUL
    let in_runner_type = JobDeclaration::new("nul\u{0}type").with_max_attempts(1);
    producer.declare(&in_runner_type).await;
    let in_producer = JobDeclaration::new(&runner_type).with_max_attempts(1);
    producer
        .declare_payload(in_producer.payload("projects\u{0}"))
        .await;
    let in_source = JobDeclaration::new(&runner_type)
        .with_max_attempts(1)
        .with_source("projects\u{0}", Uuid::now_v7());
    producer.declare(&in_source).await;
    let refused_elsewhere = JobDeclaration::new(&runner_type)
        .with_max_attempts(1)
        .with_priority(99)
        .with_source("projects\u{0}", Uuid::now_v7());
    producer.declare(&refused_elsewhere).await;

    // Then: each creation gets its definite outcome, its refusal named in the params with the
    // refused value marked where its NUL was — and no NUL anywhere in the rejection
    for (job_id, reason, field, value) in [
        (
            in_runner_type.job_id,
            "invalid_segment",
            Some("runner_type"),
            Some("nul\u{FFFD}type"),
        ),
        (
            in_producer.job_id,
            "invalid_segment",
            Some("producer"),
            Some("projects\u{FFFD}"),
        ),
        (
            in_source.job_id,
            "invalid_segment",
            Some("producer"),
            Some("projects\u{FFFD}"),
        ),
        (refused_elsewhere.job_id, "invalid_priority", None, None),
    ] {
        let rejected = events
            .expect_one(wire::FACT_CREATION_REJECTED, job_id, LONG)
            .await;
        let payload = rejected.payload();
        assert_eq!(payload["reason_code"], json!(reason), "{payload}");
        let params = &payload["params"];
        assert_eq!(params["jobId"], json!(job_id.to_string()), "{payload}");
        assert_eq!(
            params.get("field").and_then(Value::as_str),
            field,
            "{payload}"
        );
        assert_eq!(
            params.get("value").and_then(Value::as_str),
            value,
            "{payload}"
        );
        assert!(
            !payload.to_string().contains("\\u0000"),
            "a rejection holds no NUL, or the store could not keep it: {payload}"
        );
        events.expect_none(wire::FACT_QUEUED, job_id, QUIET).await;
    }
    // Then: a source that does not read as a producer key is not echoed — it names no source —
    // while the entity the producer named is
    for declaration in [&in_source, &refused_elsewhere] {
        let rejected = events
            .expect_one(wire::FACT_CREATION_REJECTED, declaration.job_id, LONG)
            .await;
        let params = &rejected.payload()["params"];
        assert!(params.get("sourceBc").is_none(), "{params}");
        assert!(params["sourceEntityId"].is_string(), "{params}");
    }

    // Then: every one was answered, so none was discarded
    assert_eq!(discarded_commands(&client).await, every_verb_at(0.0));
    events.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_called_creation_the_store_cannot_hold_is_answered_to_its_caller_in_its_lineage() {
    // Given: a live Run of a root Job that holds an address, and the event log
    let fixture = JobsFixture::start().await;
    let client = fixture.gql();
    let events = EventLog::open_v2(fixture.fabric()).await;
    let caller = caller(&fixture, "nul-call").await;
    let producer = Producer::new(fixture.fabric(), "projects");

    // When: the Run calls a background child and a sync child whose configuration holds a NUL
    let background = Uuid::now_v7();
    producer
        .send_v3(
            wire::VERB_CREATE,
            call_with_config(&caller, background, "BACKGROUND", Some(caller.address)),
        )
        .await;
    let sync = Uuid::now_v7();
    producer
        .send_v3(
            wire::VERB_CREATE,
            call_with_config(&caller, sync, "SYNC", None),
        )
        .await;

    // Then: each is rejected as a malformed payload in the lineage of the calling Run
    for job_id in [background, sync] {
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
            payload["parent_job_id"],
            json!(caller.root.to_string()),
            "{payload}"
        );
        assert_eq!(
            payload["initial_job_id"],
            json!(caller.root.to_string()),
            "{payload}"
        );
    }
    // Then: the background caller reads the refusal notice at its address, naming the Job
    let seen = wait_for_job_notice(
        &fixture,
        &caller.work,
        Some(caller.address),
        "REFUSED",
        Some(background),
    )
    .await;
    let told: Vec<&Value> = seen
        .iter()
        .filter(|item| item["noticeType"] == "REFUSED")
        .collect();
    assert_eq!(told.len(), 1, "{seen:?}");
    let words = told[0]["message"].as_str().unwrap_or_default();
    assert!(
        words.contains(&format!("Job {background} was not created")),
        "{words}"
    );

    assert_eq!(discarded_commands(&client).await, every_verb_at(0.0));
    events.stop().await;
    fixture.shutdown().await;
}

fn call_with_config(caller: &Caller<'_>, job: Uuid, mode: &str, address: Option<Uuid>) -> Value {
    json!({
        "job_id": job.to_string(),
        "runner_type": caller.pair.child.runner_type,
        "producer": "projects",
        "parent_job_id": caller.root.to_string(),
        "mode": mode,
        "caller_address": address.map(|address| address.to_string()),
        "acting_run_id": runner::run_id(&caller.trigger).to_string(),
        "acting_instance_key": caller.pair.parent.instance_key,
        "max_attempts": 1,
        "config": { "prompt": WITH_NUL },
    })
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
