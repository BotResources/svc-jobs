//! The context of a Job, as a creator gives it and a runner reads it.

use std::time::Duration;

use async_nats::jetstream::consumer::pull;
use br_test_harness::TestNats;
use serde_json::{Value, json};
use tokio::time::Instant;
use uuid::Uuid;

use super::db::Durable;
use super::fixture::JobsFixture;
use super::runner::FakeRunner;
use super::{LONG, wire};

pub const JOB_CONTEXT: &str = r#"
query($id: UUID!) {
  jobsJob(id: $id) { job { id status context } }
}
"#;

/// The context the admin Job view shows.
pub async fn context_of(fixture: &JobsFixture, job_id: Uuid) -> Value {
    let response = fixture
        .gql()
        .query(
            fixture.admin(),
            JOB_CONTEXT,
            json!({ "id": job_id.to_string() }),
        )
        .await;
    super::gql::data_of(&response, "jobsJob")["job"]["context"].clone()
}

/// A consumer of the version 3 triggers of the runner's type appears on the
/// trigger stream, as a runner on a kit that reads the context would declare
/// it; the instance then reads its triggers on the version 3 subject.
pub async fn read_v3_triggers(nats: &TestNats, runner: &mut FakeRunner<'_>) {
    let stream = nats
        .jetstream()
        .get_stream(wire::TRIGGER_STREAM)
        .await
        .expect("the trigger stream is declared before the service boots");
    stream
        .create_consumer(pull::Config {
            durable_name: Some(format!("runner_v3_{}", runner.runner_type)),
            filter_subject: wire::trigger_v3_subject(&runner.runner_type),
            ..pull::Config::default()
        })
        .await
        .expect("a consumer of the version 3 triggers is created");
    runner.trigger_version = 3;
}

/// Waits until Jobs has seen the consumer of the version 3 triggers of the
/// type, and so publishes version 3 to it.
pub async fn await_v3(durable: &Durable, runner_type: &str) {
    let deadline = Instant::now() + LONG;
    loop {
        let seen: i64 =
            sqlx::query_scalar("SELECT count(*) FROM trigger_v3_runner_types WHERE type_key = $1")
                .bind(runner_type)
                .fetch_one(durable.pool())
                .await
                .expect("reading the runner types moved to version 3");
        if seen == 1 {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "Jobs never saw the consumer of the version 3 triggers of {runner_type}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// A claim of wire version 3, answered with the raw reply.
pub async fn claim_v3(nats: &TestNats, runner: &FakeRunner<'_>, wait: Duration) -> Value {
    let wait_ms = u64::try_from(wait.as_millis()).expect("a test-scale wait");
    let payload = serde_json::to_vec(&json!({
        "version": 3,
        "instance_key": runner.instance_key,
        "claim_id": Uuid::now_v7().to_string(),
        "wait_ms": wait_ms,
    }))
    .expect("a claim serializes");
    let message = tokio::time::timeout(
        wait + super::claim::REPLY_MARGIN,
        nats.client().request(
            format!("jobs.claim.v3.{}", runner.runner_type),
            payload.into(),
        ),
    )
    .await
    .expect("a claim of version 3 is answered")
    .expect("a claim of version 3 finds Jobs");
    serde_json::from_slice(&message.payload).expect("a claim reply is JSON")
}

/// Claims on version 3 until a run is served.
pub async fn claim_v3_until_served(
    nats: &TestNats,
    runner: &FakeRunner<'_>,
    wait: Duration,
) -> Value {
    let deadline = Instant::now() + LONG;
    loop {
        let reply = claim_v3(nats, runner, wait).await;
        assert_eq!(
            reply["version"], 3,
            "a claim of version 3 gets version 3: {reply}"
        );
        if reply["run"].is_object() {
            return reply;
        }
        assert!(
            reply.get("reason").is_none_or(Value::is_null),
            "an unserved claim is empty, not refused: {reply}"
        );
        assert!(
            Instant::now() < deadline,
            "no claim of version 3 was served"
        );
    }
}

/// A map of `count` keys whose values fill exactly `bytes` bytes in all.
pub fn context_of_size(count: usize, bytes: usize) -> Value {
    let keys: Vec<String> = (0..count).map(|n| format!("k{n:02}")).collect();
    let key_bytes: usize = keys.iter().map(String::len).sum();
    let mut left = bytes - key_bytes;
    let mut map = serde_json::Map::new();
    for (index, key) in keys.iter().enumerate() {
        let share = left / (count - index);
        left -= share;
        map.insert(key.clone(), json!("v".repeat(share)));
    }
    Value::Object(map)
}
