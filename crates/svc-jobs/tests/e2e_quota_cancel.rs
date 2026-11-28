//! Jobs 0.10 — `STOP_AND_CANCEL`: the cancel of a blocked user's work, and
//! the cause that only a quota cancel writes on a cancel entry.

mod support;

use std::time::Duration;

use br_test_harness::TestNats;
use serde::Deserialize;
use serde_json::{Value, json};
use support::events::EventLog;
use support::fixture::{JobsFixture, Knobs};
use support::own_jobs;
use support::producer::{JobDeclaration, Producer};
use support::quota::{self, CAUSE_QUOTA_EXHAUSTED, STOP_AND_CANCEL};
use support::runner::{self, FakeRunner};
use support::{LONG, QUIET, claim, dispatch, gql, wire};
use uuid::Uuid;

/// A cancel entry as a reader of version 1 knows it: no `cause` field.
#[derive(Debug, Deserialize)]
struct CancelRunV1 {
    version: u8,
    run_id: Uuid,
}

fn read_as_v1(entry: &Value) -> CancelRunV1 {
    serde_json::from_value(entry.clone())
        .unwrap_or_else(|error| panic!("a version 1 reader decodes every cancel entry: {error}"))
}

fn stop_and_cancel(backstop_interval_seconds: u64) -> Knobs {
    Knobs {
        backstop_interval_seconds,
        ..quota::on(Some(STOP_AND_CANCEL))
    }
}

fn assert_quota_entry(entry: &Value, run: Uuid) {
    assert_eq!(
        entry,
        &json!({ "version": 1, "run_id": run.to_string(), "cause": CAUSE_QUOTA_EXHAUSTED }),
        "a quota cancel entry carries the cause QUOTA_EXHAUSTED, at version 1"
    );
}

/// Registry test "STOP_AND_CANCEL cancels the running Jobs of a user who
/// becomes blocked" (01a22327-a64b-700d-915a-51d664c99833).
#[tokio::test]
async fn stop_and_cancel_cancels_the_running_jobs_of_a_user_who_becomes_blocked() {
    // Given: quota on in STOP_AND_CANCEL
    let fixture = JobsFixture::start_with(stop_and_cancel(30)).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let (client, admin) = (fixture.gql(), fixture.admin());
    let producer = Producer::new(fixture.fabric(), "projects");
    let (u, v) = (Uuid::now_v7(), Uuid::now_v7());
    let mut top = quota::served(&fixture, "cancel-top").await;
    let mut below = quota::served(&fixture, "cancel-below").await;
    let unserved = wire::unique_runner_type("cancel-waiting");

    // Given: U has a running Job A with a running child B and a waiting Job C
    let (a, a_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
    let b = quota::call_from(&fixture, &top, &a_trigger, &below.runner_type, "SYNC", None).await;
    let b_trigger = below.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&b_trigger), b);
    below.start_applied(&fixture, &b_trigger).await;
    let c = JobDeclaration::new(&unserved).triggered_by_user(u);
    producer.declare(&c).await;
    events.expect_one(wire::FACT_QUEUED, c.job_id, LONG).await;
    // Given: V has a running Job D, and a Job E runs for no user
    let (d, d_trigger) = quota::running_root(&fixture, &producer, &mut top, v).await;
    let e = JobDeclaration::new(&top.runner_type);
    producer.declare(&e).await;
    let e_trigger = top.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&e_trigger), e.job_id);
    top.start_applied(&fixture, &e_trigger).await;

    // When: an entry blocking U is written
    quota::block(fixture.nats(), u).await;

    // Then: A, B and C become CANCELLED, as an administrator's cancel leaves them
    for job in [a, b, c.job_id] {
        gql::wait_for_status(&client, admin, job, "CANCELLED", LONG).await;
        events.expect_one(wire::FACT_CANCELLED, job, LONG).await;
        assert_eq!(
            gql::job(&client, admin, job).await["resolution"]["kind"],
            json!("CANCELLED")
        );
    }
    // Then: the cancel entries of the Runs of A and B carry the cause QUOTA_EXHAUSTED
    let a_run = runner::run_id(&a_trigger);
    let b_run = runner::run_id(&b_trigger);
    assert_quota_entry(&top.await_cancel_entry(a_run, LONG).await, a_run);
    assert_quota_entry(&below.await_cancel_entry(b_run, LONG).await, b_run);

    // Then: D and E go on
    top.expect_no_cancel_entry(runner::run_id(&d_trigger), QUIET)
        .await;
    top.expect_no_cancel_entry(runner::run_id(&e_trigger), QUIET)
        .await;
    for job in [d, e.job_id] {
        assert_eq!(gql::status_of(&client, admin, job).await, "IN_PROGRESS");
    }

    // Then: new Jobs for U, with or without a parent, are rejected quota_exhausted
    let without_parent = JobDeclaration::new(&top.runner_type).triggered_by_user(u);
    producer.declare(&without_parent).await;
    quota::expect_quota_refusal(&events, without_parent.job_id).await;
    let with_parent = JobDeclaration::new(&below.runner_type)
        .triggered_by_user(u)
        .with_parent(a);
    producer.declare(&with_parent).await;
    quota::expect_quota_refusal(&events, with_parent.job_id).await;
    fixture.shutdown().await;
}

/// Review N8: every pod watches the bucket and sweeps; each Job of the blocked
/// user is still cancelled once.
#[tokio::test]
async fn two_pods_in_stop_and_cancel_cancel_each_job_of_a_blocked_user_once() {
    // Given: two pods in STOP_AND_CANCEL, and U's running Job A, its running child B
    // and a waiting Job C
    let fixture = JobsFixture::start_cluster(2, stop_and_cancel(30)).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let u = Uuid::now_v7();
    let mut top = quota::served(&fixture, "two-pods-top").await;
    let mut below = quota::served(&fixture, "two-pods-below").await;
    let (a, a_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
    let b = quota::call_from(&fixture, &top, &a_trigger, &below.runner_type, "SYNC", None).await;
    let b_trigger = below.next_trigger(LONG).await;
    below.start_applied(&fixture, &b_trigger).await;
    let c = JobDeclaration::new(&wire::unique_runner_type("two-pods-waiting")).triggered_by_user(u);
    producer.declare(&c).await;
    events.expect_one(wire::FACT_QUEUED, c.job_id, LONG).await;

    // When: an entry blocking U is written, and both pods see it
    quota::block(fixture.nats(), u).await;

    // Then: A, B and C are cancelled, each by one cancelled event only
    for job in [a, b, c.job_id] {
        gql::wait_for_status(&fixture.gql(), fixture.admin(), job, "CANCELLED", LONG).await;
        events.expect_one(wire::FACT_CANCELLED, job, LONG).await;
    }
    tokio::time::sleep(QUIET).await;
    for job in [a, b, c.job_id] {
        assert_eq!(
            events.count_of(wire::FACT_CANCELLED, job),
            1,
            "two pods cancel the Job {job} once"
        );
    }
    let a_run = runner::run_id(&a_trigger);
    assert_quota_entry(&top.await_cancel_entry(a_run, LONG).await, a_run);
    fixture.shutdown().await;
}

/// Registry test "STOP_AND_CANCEL applies at start to entries already in the
/// bucket" (01a22327-ac10-71d8-8933-179b08d3a5ef).
#[tokio::test]
async fn stop_and_cancel_applies_at_start_to_entries_already_in_the_bucket() {
    // Given: quota on in STOP_AND_CANCEL, user U with a waiting Job A and a running Job R,
    // whose runner keeps its own connection while Jobs restarts
    let knobs = stop_and_cancel(30);
    let mut fixture = JobsFixture::start_with(stop_and_cancel(30)).await;
    let runner_bus = TestNats::setup_on(&fixture.fabric().url()).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let u = Uuid::now_v7();
    let mut served = FakeRunner::new(
        &runner_bus,
        &wire::unique_runner_type("at-start"),
        "instance-a",
    )
    .declaring_capacity(3);
    served.connect().await;
    dispatch::await_live_instances(
        &fixture.gql(),
        fixture.admin(),
        &served.runner_type,
        1,
        LONG,
    )
    .await;
    let waiting =
        JobDeclaration::new(&wire::unique_runner_type("at-start-waiting")).triggered_by_user(u);
    let running = JobDeclaration::new(&served.runner_type).triggered_by_user(u);
    {
        let producer = Producer::new(fixture.fabric(), "projects");
        producer.declare(&waiting).await;
        producer.declare(&running).await;
    }
    events
        .expect_one(wire::FACT_QUEUED, waiting.job_id, LONG)
        .await;
    let running_trigger = served.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&running_trigger), running.job_id);
    served.start_applied(&fixture, &running_trigger).await;

    // Given: Jobs is stopped, and an entry blocking U is written meanwhile
    fixture.stop_all().await;
    quota::block(&runner_bus, u).await;

    // When: Jobs starts
    fixture.start_again(&knobs).await;

    // Then: A is cancelled, and so is R, whose cancel entry carries the cause
    for job in [waiting.job_id, running.job_id] {
        gql::wait_for_status(&fixture.gql(), fixture.admin(), job, "CANCELLED", LONG).await;
    }
    let run = runner::run_id(&running_trigger);
    assert_quota_entry(&served.await_cancel_entry(run, LONG).await, run);

    // When: Jobs restarts a second time
    fixture.stop_all().await;
    fixture.start_again(&knobs).await;
    tokio::time::sleep(QUIET).await;

    // Then: nothing more changes: one cancel each, and the Jobs stay CANCELLED
    for job in [waiting.job_id, running.job_id] {
        assert_eq!(events.count_of(wire::FACT_CANCELLED, job), 1);
        assert_eq!(
            gql::status_of(&fixture.gql(), fixture.admin(), job).await,
            "CANCELLED"
        );
    }
    drop(served);
    runner_bus.cleanup().await;
    fixture.shutdown().await;
}

/// Registry test "Only a quota cancel carries a cause"
/// (01a22327-b306-7128-974b-8513de444c89).
#[tokio::test]
async fn only_a_quota_cancel_carries_a_cause() {
    // Given: quota on in STOP_AND_CANCEL, a short claim reservation and a sweeping backstop
    let fixture = JobsFixture::start_with(Knobs {
        claim_reservation_seconds: 4,
        claim_max_wait_seconds: 2,
        ..stop_and_cancel(1)
    })
    .await;
    let (client, admin) = (fixture.gql(), fixture.admin());
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut served = quota::served(&fixture, "causes").await;
    let mut started = Vec::new();
    for runs_for in [None, None, Some(Uuid::now_v7())] {
        let declaration = match runs_for {
            Some(user) => JobDeclaration::new(&served.runner_type).triggered_by_user(user),
            None => JobDeclaration::new(&served.runner_type),
        };
        producer.declare(&declaration).await;
        let trigger = served.next_trigger(LONG).await;
        served.start_applied(&fixture, &trigger).await;
        started.push((declaration.job_id, runs_for, trigger));
    }
    let mut entries = Vec::new();

    // When: the Requester cancels its Job
    let (by_requester, _, trigger) = &started[0];
    producer.cancel(*by_requester).await;
    entries.push(
        served
            .await_cancel_entry(runner::run_id(trigger), LONG)
            .await,
    );

    // When: an administrator cancels a Job
    let (by_admin, _, trigger) = &started[1];
    gql::expect_success(
        &gql::cancel_job(&client, admin, Uuid::now_v7(), *by_admin).await,
        wire::FIELD_CANCEL_JOB,
        "an administrator cancels a Job",
    );
    entries.push(
        served
            .await_cancel_entry(runner::run_id(trigger), LONG)
            .await,
    );

    // When: the user a Job runs for cancels it
    let (by_user, user, trigger) = &started[2];
    let passport = own_jobs::user(user.expect("this Job runs for a user"), "Yan");
    gql::expect_success(
        &gql::cancel_job(&client, &passport, Uuid::now_v7(), *by_user).await,
        wire::FIELD_CANCEL_JOB,
        "the user a Job runs for cancels it",
    );
    entries.push(
        served
            .await_cancel_entry(runner::run_id(trigger), LONG)
            .await,
    );

    // When: a Run outlives the maximum duration of its runner type
    let mut bounded = quota::served(&fixture, "causes-bounded").await;
    gql::expect_success(
        &dispatch::set_max_run_duration(&client, admin, &bounded.runner_type, 3).await,
        wire::FIELD_SET_MAX_RUN_DURATION,
        "a type bounded to three seconds",
    );
    producer
        .declare(&JobDeclaration::new(&bounded.runner_type).with_max_attempts(1))
        .await;
    let overrun = bounded.next_trigger(LONG).await;
    bounded.start_applied(&fixture, &overrun).await;
    entries.push(
        bounded
            .await_cancel_entry(runner::run_id(&overrun), LONG)
            .await,
    );

    // When: a claimed Run is never started and its reservation is lost
    let claiming = quota::served(&fixture, "causes-claim").await;
    dispatch::switch_to_claim(&client, admin, &claiming.runner_type).await;
    producer
        .declare(&JobDeclaration::new(&claiming.runner_type).with_max_attempts(1))
        .await;
    let lost = claim::claim_until_served(
        fixture.nats(),
        &claiming,
        Duration::from_secs(1),
        LONG,
        "the claim of the run that is lost",
    )
    .await;
    entries.push(
        claiming
            .await_cancel_entry(runner::run_id(&lost), LONG)
            .await,
    );

    // Then: each of these entries carries the run id and no cause
    for entry in &entries {
        assert!(entry.get("cause").is_none(), "no cause: {entry}");
        assert_eq!(entry["version"], json!(1), "{entry}");
        assert!(entry["run_id"].is_string(), "{entry}");
    }

    // When: quota enforcement cancels the running Job of a user who becomes blocked
    let blocked = Uuid::now_v7();
    let (_, trigger) = quota::running_root(&fixture, &producer, &mut served, blocked).await;
    quota::block(fixture.nats(), blocked).await;
    let run = runner::run_id(&trigger);
    let quota_entry = served.await_cancel_entry(run, LONG).await;
    // Then: its entry carries the cause QUOTA_EXHAUSTED, at version 1
    assert_quota_entry(&quota_entry, run);

    // Then: a reader that does not know the cause field decodes every entry
    for entry in entries.iter().chain([&quota_entry]) {
        let read = read_as_v1(entry);
        assert_eq!(read.version, 1);
        assert_eq!(json!(read.run_id.to_string()), entry["run_id"]);
    }
    fixture.shutdown().await;
}
