//! Quota enforcement as a deployment sees it: the blocked users bucket the
//! quota service writes, the settings Jobs reads at start, and the entry it
//! publishes.

use std::time::Duration;

use br_core_auth::Passport;
use br_test_harness::{FabricTestNats, GraphqlClient, TestNats, wait_until};
use br_util_nats_fabric::KvKey;
use chrono::{DateTime, TimeDelta, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use super::events::EventLog;
use super::fixture::{JobsFixture, Knobs, runner_access};
use super::gesture::{self, Work};
use super::producer::{JobDeclaration, Producer};
use super::runner::{self, FakeRunner};
use super::surface::{self, Agent};
use super::{LONG, gql, wire};

pub const BUCKET: &str = "JOBS_QUOTA_BLOCKED";
pub const ENFORCEMENT_KEY: &str = "jobs.quota_enforcement";
pub const QUOTA_EXHAUSTED: &str = "quota_exhausted";
pub const CAUSE_QUOTA_EXHAUSTED: &str = "QUOTA_EXHAUSTED";

pub const STOP_NEW_TOP_JOBS: &str = "STOP_NEW_TOP_JOBS";
pub const STOP_NEW_JOBS: &str = "STOP_NEW_JOBS";
pub const STOP_AND_CANCEL: &str = "STOP_AND_CANCEL";

/// Quota on, the bucket declared before the boot, in `mode` (unset: the
/// default mode).
pub fn on(mode: Option<&str>) -> Knobs {
    let mut chart_env = vec![("JOBS_QUOTA_ENABLED".to_owned(), "true".to_owned())];
    if let Some(mode) = mode {
        chart_env.push(("JOBS_QUOTA_ENFORCEMENT".to_owned(), mode.to_owned()));
    }
    Knobs {
        chart_env,
        quota_bucket: true,
        ..Knobs::default()
    }
}

/// The settings alone, with no bucket declared.
pub fn settings(enabled: &str, mode: Option<&str>) -> Knobs {
    let mut chart_env = vec![("JOBS_QUOTA_ENABLED".to_owned(), enabled.to_owned())];
    if let Some(mode) = mode {
        chart_env.push(("JOBS_QUOTA_ENFORCEMENT".to_owned(), mode.to_owned()));
    }
    Knobs {
        chart_env,
        ..Knobs::default()
    }
}

pub async fn declare_bucket(nats: &TestNats) {
    nats.create_kv(BUCKET).await;
}

pub async fn bucket_exists(nats: &TestNats) -> bool {
    nats.jetstream().get_key_value(BUCKET).await.is_ok()
}

/// The value the bucket holds for `user`, if any.
pub async fn entry_of(nats: &TestNats, user: Uuid) -> Option<Value> {
    let store = nats
        .jetstream()
        .get_key_value(BUCKET)
        .await
        .expect("the blocked users bucket is declared");
    store
        .get(key_of(user))
        .await
        .expect("the blocked users bucket reads")
        .map(|value| serde_json::from_slice(&value).expect("the quota service writes JSON"))
}

pub fn key_of(user: Uuid) -> String {
    user.as_hyphenated().to_string()
}

pub async fn put_raw(nats: &TestNats, user: Uuid, value: Vec<u8>) {
    let store = nats
        .jetstream()
        .get_key_value(BUCKET)
        .await
        .expect("the blocked users bucket is declared");
    store
        .put(key_of(user), value.into())
        .await
        .expect("the quota service writes the blocked users bucket");
}

pub async fn block_until(nats: &TestNats, user: Uuid, until: DateTime<Utc>) {
    let value = json!({ "version": 1, "blocked_until": until.to_rfc3339() });
    put_raw(nats, user, value.to_string().into_bytes()).await;
}

pub async fn block(nats: &TestNats, user: Uuid) {
    block_until(nats, user, Utc::now() + TimeDelta::days(1)).await;
}

pub async fn unblock(nats: &TestNats, user: Uuid) {
    let store = nats
        .jetstream()
        .get_key_value(BUCKET)
        .await
        .expect("the blocked users bucket is declared");
    store
        .delete(key_of(user))
        .await
        .expect("the quota service deletes an entry");
}

pub async fn enforcement(fabric: &FabricTestNats) -> Option<Value> {
    fabric
        .pl_reader::<Value>()
        .await
        .get(&KvKey::new(ENFORCEMENT_KEY).expect("the key is a valid KV key"))
        .await
        .unwrap_or_else(|error| panic!("reading {ENFORCEMENT_KEY}: {error}"))
}

pub async fn assert_published(fabric: &FabricTestNats, enabled: bool, mode: &str) {
    let entry = enforcement(fabric)
        .await
        .unwrap_or_else(|| panic!("{ENFORCEMENT_KEY} is in Published Language once Jobs started"));
    assert_eq!(
        entry,
        json!({ "version": 1, "enabled": enabled, "mode": mode }),
        "Jobs publishes whether quota is on and its mode"
    );
}

/// A served runner type with room for several runs.
pub async fn served<'a>(fixture: &'a JobsFixture, label: &str) -> FakeRunner<'a> {
    let mut runner = FakeRunner::new(
        fixture.nats(),
        &wire::unique_runner_type(label),
        "instance-a",
    )
    .declaring_capacity(5);
    runner.connect().await;
    super::dispatch::await_live_instances(
        &fixture.gql(),
        fixture.admin(),
        &runner.runner_type,
        1,
        LONG,
    )
    .await;
    runner
}

/// A root Job declared for `user` on `runner`, started.
pub async fn running_root(
    fixture: &JobsFixture,
    producer: &Producer<'_>,
    runner: &mut FakeRunner<'_>,
    user: Uuid,
) -> (Uuid, Value) {
    let root = JobDeclaration::new(&runner.runner_type)
        .triggered_by_user(user)
        .with_max_attempts(2);
    producer.declare(&root).await;
    let trigger = runner.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&trigger), root.job_id);
    runner.start_applied(fixture, &trigger).await;
    (root.job_id, trigger)
}

/// Registers one agent with an inbox on a started Run; its id is the address.
pub async fn address_of(fixture: &JobsFixture, runner: &FakeRunner<'_>, trigger: &Value) -> Uuid {
    let agent = Agent::with_inbox();
    let address = agent.agent_id;
    let registered =
        surface::register(fixture.nats(), runner, runner::run_id(trigger), &[agent]).await;
    assert_eq!(registered["accepted"], true, "{registered}");
    address
}

/// A runner call from the Run of `caller_trigger`: a child Job of the same
/// Tree, for the same user.
pub async fn call_from(
    fixture: &JobsFixture,
    caller: &FakeRunner<'_>,
    caller_trigger: &Value,
    called_type: &str,
    mode: &str,
    caller_address: Option<Uuid>,
) -> Uuid {
    let job = Uuid::now_v7();
    let mut body = json!({
        "job_id": job.to_string(),
        "runner_type": called_type,
        "producer": "projects",
        "parent_job_id": runner::job_id(caller_trigger).to_string(),
        "mode": mode,
        "max_attempts": 1,
        "acting_run_id": runner::run_id(caller_trigger).to_string(),
        "acting_instance_key": caller.instance_key,
    });
    if let Some(address) = caller_address {
        body["caller_address"] = json!(address.to_string());
    }
    Producer::new(fixture.fabric(), "projects")
        .send_v3(wire::VERB_CREATE, body)
        .await;
    job
}

/// Waits for the `creation_rejected` of `job` and asserts it names quota.
pub async fn expect_quota_refusal(events: &EventLog, job: Uuid) -> Value {
    let rejected = events
        .expect_one(wire::FACT_CREATION_REJECTED, job, LONG)
        .await
        .payload();
    assert_eq!(
        rejected["reason_code"],
        json!(QUOTA_EXHAUSTED),
        "a blocked user's new Job is refused for quota: {rejected}"
    );
    assert!(
        rejected["params"]["blockedUntil"].is_string(),
        "the refusal says until when the user is blocked: {rejected}"
    );
    rejected
}

pub async fn assert_no_job(client: &GraphqlClient, admin: &Passport, job: Uuid) {
    let response = gql::job_response(client, admin, job).await;
    assert!(
        response["data"]["jobsJob"].is_null(),
        "a refused creation leaves no Job: {response}"
    );
    assert_eq!(
        response["errors"][0]["extensions"]["reason"],
        json!("job_not_found"),
        "{response}"
    );
}

/// The refusal notice naming `job` at `address` of the Run of `work`.
pub async fn await_notice(fixture: &JobsFixture, work: &Work, address: Uuid, job: Uuid) -> Value {
    let found = wait_until(LONG, || async {
        notices(fixture, work, address)
            .await
            .iter()
            .any(|item| item["noticeType"] == "REFUSED" && item["jobId"] == job.to_string())
    })
    .await;
    assert!(
        found,
        "the background Caller is told at its address that the call was refused"
    );
    notices(fixture, work, address)
        .await
        .into_iter()
        .find(|item| item["noticeType"] == "REFUSED" && item["jobId"] == job.to_string())
        .expect("the notice seen a moment ago is still unread")
}

async fn notices(fixture: &JobsFixture, work: &Work, address: Uuid) -> Vec<Value> {
    gesture::items(&gesture::unread(&fixture.gql(), &runner_access(), work, Some(address)).await)
}

/// Retries the FAILED Job `failed` by hand, as `passport`.
pub async fn retry(fixture: &JobsFixture, passport: &Passport, failed: Uuid) -> Value {
    let resolution =
        gql::job_view(&fixture.gql(), fixture.admin(), failed).await["job"]["resolution"]["id"]
            .as_str()
            .and_then(|id| Uuid::parse_str(id).ok())
            .expect("a failed Job names its resolution");
    gql::manual_retry_job(
        &fixture.gql(),
        passport,
        Uuid::now_v7(),
        failed,
        Uuid::now_v7(),
        resolution,
    )
    .await
}

/// A Job with no parent declared for `user` on `runner`, which fails for good.
pub async fn failed_top(
    fixture: &JobsFixture,
    producer: &Producer<'_>,
    runner: &mut FakeRunner<'_>,
    user: Uuid,
) -> Uuid {
    let failing = JobDeclaration::new(&runner.runner_type)
        .triggered_by_user(user)
        .with_max_attempts(1);
    producer.declare(&failing).await;
    let trigger = runner.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&trigger), failing.job_id);
    runner.start_applied(fixture, &trigger).await;
    runner
        .fail_run(&trigger, "PERMANENT", "provider_refused", None)
        .await;
    gql::wait_for_status(
        &fixture.gql(),
        fixture.admin(),
        failing.job_id,
        "FAILED",
        LONG,
    )
    .await;
    failing.job_id
}

/// The manual retry of `view` is blocked `quota_exhausted`, and says until when.
pub fn assert_retry_blocked_for_quota(view: &Value, what: &str) {
    assert_eq!(
        gql::assert_blocked(view, "manual_retry"),
        QUOTA_EXHAUSTED,
        "{what}: {view}"
    );
    assert!(
        gql::affordance(view, "manual_retry")["params"]["blockedUntil"].is_string(),
        "{what}: the affordance says until when the user is blocked: {view}"
    );
}

/// `restartable_now` of `agent` in a runner's `list_agents` reply.
pub fn restartable_in_listing(listing: &Value, agent: Uuid) -> Value {
    assert_eq!(
        listing["accepted"], true,
        "the listing is served: {listing}"
    );
    listing["agents"]
        .as_array()
        .and_then(|agents| {
            agents
                .iter()
                .find(|listed| listed["agent_id"] == agent.to_string())
        })
        .map(|listed| listed["restartable_now"].clone())
        .unwrap_or_else(|| panic!("the agent {agent} is listed: {listing}"))
}

/// Polls `check` until it holds or `timeout` passes.
pub async fn eventually<F, Fut>(timeout: Duration, what: &str, check: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    assert!(
        wait_until(timeout, check).await,
        "{what} within {timeout:?}"
    );
}
