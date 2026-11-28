//! Jobs 0.10 — quota enforcement at the creation of a Job: what each mode
//! refuses to a blocked user, and what it never refuses.

mod support;

use chrono::{TimeDelta, Utc};
use serde_json::json;
use support::events::EventLog;
use support::fixture::JobsFixture;
use support::gesture::Work;
use support::producer::{JobDeclaration, Producer};
use support::quota::{self, STOP_AND_CANCEL, STOP_NEW_JOBS, STOP_NEW_TOP_JOBS};
use support::{LONG, QUIET, gql, runner, wire};
use uuid::Uuid;

/// Registry test "STOP_NEW_TOP_JOBS refuses a new Job with no parent only"
/// (01a22327-9b28-78cd-abad-4fdc652f3dde).
#[tokio::test]
async fn stop_new_top_jobs_refuses_a_new_job_with_no_parent_only() {
    // Given: quota on with JOBS_QUOTA_ENFORCEMENT unset, and a running Job A of user U
    let fixture = JobsFixture::start_with(quota::on(None)).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let (client, admin) = (fixture.gql(), fixture.admin());
    let producer = Producer::new(fixture.fabric(), "projects");
    let user = Uuid::now_v7();
    let mut caller = quota::served(&fixture, "top-only").await;
    let mut called = quota::served(&fixture, "top-only-called").await;
    let (a, a_trigger) = quota::running_root(&fixture, &producer, &mut caller, user).await;

    // When: an entry blocks U until tomorrow
    quota::block(fixture.nats(), user).await;

    // Then: a new Job with no parent for U is rejected quota_exhausted, and no Job exists
    let top = JobDeclaration::new(&caller.runner_type).triggered_by_user(user);
    producer.declare(&top).await;
    quota::expect_quota_refusal(&events, top.job_id).await;
    quota::assert_no_job(&client, admin, top.job_id).await;
    events
        .expect_none(wire::FACT_QUEUED, top.job_id, QUIET)
        .await;

    // Then: a runner call of A's Run, a child Job of U, is accepted and dispatched
    let child = quota::call_from(
        &fixture,
        &caller,
        &a_trigger,
        &called.runner_type,
        "SYNC",
        None,
    )
    .await;
    events.expect_one(wire::FACT_QUEUED, child, LONG).await;
    assert_eq!(runner::job_id(&called.next_trigger(LONG).await), child);

    // Then: A goes on: it fails transiently, is retried automatically, and completes
    caller
        .fail_run(&a_trigger, "TRANSIENT", "provider_unavailable", None)
        .await;
    let retry = caller.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&retry), a, "the retry of A is dispatched");
    assert_eq!(runner::attempt_number(&retry), 2);
    caller.start_applied(&fixture, &retry).await;
    caller.complete_run(&retry).await;
    producer.finish(a).await;
    gql::wait_for_status(&client, admin, a, "COMPLETED", LONG).await;
    caller
        .expect_no_cancel_entry(runner::run_id(&retry), QUIET)
        .await;

    // Then: Published Language says quota is on, in the default mode
    quota::assert_published(fixture.fabric(), true, STOP_NEW_TOP_JOBS).await;
    fixture.shutdown().await;
}

/// Registry test "STOP_NEW_JOBS refuses child Jobs too"
/// (01a22327-a0a6-7d95-b54d-6aba283f9c30).
#[tokio::test]
async fn stop_new_jobs_refuses_child_jobs_too() {
    // Given: quota on in STOP_NEW_JOBS, a running Job A of U with an address, and an entry blocking U
    let fixture = JobsFixture::start_with(quota::on(Some(STOP_NEW_JOBS))).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let (client, admin) = (fixture.gql(), fixture.admin());
    let producer = Producer::new(fixture.fabric(), "projects");
    let user = Uuid::now_v7();
    let mut caller = quota::served(&fixture, "stop-new").await;
    let mut called = quota::served(&fixture, "stop-new-called").await;
    let (a, a_trigger) = quota::running_root(&fixture, &producer, &mut caller, user).await;
    let address = quota::address_of(&fixture, &caller, &a_trigger).await;
    quota::block(fixture.nats(), user).await;

    // When: a Job with no parent is created for U
    let top = JobDeclaration::new(&caller.runner_type).triggered_by_user(user);
    producer.declare(&top).await;
    // Then: it is rejected quota_exhausted
    quota::expect_quota_refusal(&events, top.job_id).await;
    quota::assert_no_job(&client, admin, top.job_id).await;

    // When: A's Run calls a runner, sync then background
    let sync = quota::call_from(
        &fixture,
        &caller,
        &a_trigger,
        &called.runner_type,
        "SYNC",
        None,
    )
    .await;
    let background = quota::call_from(
        &fixture,
        &caller,
        &a_trigger,
        &called.runner_type,
        "BACKGROUND",
        Some(address),
    )
    .await;
    // Then: each call is rejected quota_exhausted and leaves no Job
    for call in [sync, background] {
        quota::expect_quota_refusal(&events, call).await;
        quota::assert_no_job(&client, admin, call).await;
    }
    called.expect_no_trigger(QUIET).await;
    // Then: the background Caller also finds the refusal notice at its address
    let notice = quota::await_notice(
        &fixture,
        &Work::of(&caller, &a_trigger),
        address,
        background,
    )
    .await;
    assert!(
        notice["message"]
            .as_str()
            .is_some_and(|words| words.contains("quota")),
        "the notice says in plain words that quota refused the call: {notice}"
    );

    // Then: A itself is not cancelled and can complete
    caller
        .expect_no_cancel_entry(runner::run_id(&a_trigger), QUIET)
        .await;
    caller.complete_run(&a_trigger).await;
    producer.finish(a).await;
    gql::wait_for_status(&client, admin, a, "COMPLETED", LONG).await;
    quota::assert_published(fixture.fabric(), true, STOP_NEW_JOBS).await;
    fixture.shutdown().await;
}

/// Registry test "An expired or unreadable entry blocks nobody"
/// (01a22327-b8de-7f4b-80ce-25886d829047).
#[tokio::test]
async fn an_expired_or_unreadable_entry_blocks_nobody() {
    // Given: quota on in STOP_NEW_JOBS
    let fixture = JobsFixture::start_with(quota::on(Some(STOP_NEW_JOBS))).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("quota-entries");
    let (u, v, w) = (Uuid::now_v7(), Uuid::now_v7(), Uuid::now_v7());

    // When: U's entry ended a minute ago
    quota::block_until(fixture.nats(), u, Utc::now() - TimeDelta::minutes(1)).await;
    let for_u = JobDeclaration::new(&runner_type).triggered_by_user(u);
    producer.declare(&for_u).await;
    // Then: U's new Job with no parent is accepted
    events
        .expect_one(wire::FACT_QUEUED, for_u.job_id, LONG)
        .await;

    // When: V's entry is not a QuotaBlock
    quota::put_raw(
        fixture.nats(),
        v,
        json!({ "blocked": true }).to_string().into_bytes(),
    )
    .await;
    let for_v = JobDeclaration::new(&runner_type).triggered_by_user(v);
    producer.declare(&for_v).await;
    // Then: V's Job is accepted and a warning is logged
    events
        .expect_one(wire::FACT_QUEUED, for_v.job_id, LONG)
        .await;
    quota::eventually(LONG, "a warning names the unreadable entry", || async {
        let logs = fixture.logs();
        logs.contains("blocked users entry this service cannot read")
            && logs.contains(&quota::key_of(v))
    })
    .await;

    // When: W's entry ends in two seconds
    let ends = Utc::now() + TimeDelta::seconds(2);
    quota::block_until(fixture.nats(), w, ends).await;
    let refused = JobDeclaration::new(&runner_type).triggered_by_user(w);
    producer.declare(&refused).await;
    // Then: W's Job is refused quota_exhausted while the instant is ahead
    let rejection = quota::expect_quota_refusal(&events, refused.job_id).await;
    assert_eq!(
        chrono::DateTime::parse_from_rfc3339(
            rejection["params"]["blockedUntil"]
                .as_str()
                .unwrap_or_default()
        )
        .map(|instant| instant.timestamp()),
        Ok(ends.timestamp()),
        "the refusal names the instant of the entry: {rejection}"
    );
    // Then: once the instant has passed, the entry still present, W's next Job is accepted
    tokio::time::sleep_until(tokio::time::Instant::now() + std::time::Duration::from_secs(3)).await;
    assert!(
        quota::entry_of(fixture.nats(), w).await.is_some(),
        "W's entry is still in the bucket"
    );
    let accepted = JobDeclaration::new(&runner_type).triggered_by_user(w);
    producer.declare(&accepted).await;
    events
        .expect_one(wire::FACT_QUEUED, accepted.job_id, LONG)
        .await;

    // When: an entry that blocks is deleted
    let x = Uuid::now_v7();
    quota::block(fixture.nats(), x).await;
    let blocked = JobDeclaration::new(&runner_type).triggered_by_user(x);
    producer.declare(&blocked).await;
    quota::expect_quota_refusal(&events, blocked.job_id).await;
    quota::unblock(fixture.nats(), x).await;
    // Then: the next Job of its user is accepted
    let freed = JobDeclaration::new(&runner_type).triggered_by_user(x);
    producer.declare(&freed).await;
    events
        .expect_one(wire::FACT_QUEUED, freed.job_id, LONG)
        .await;
    fixture.shutdown().await;
}

/// Registry test "A Job that runs for no user is never refused by quota"
/// (01a22327-bd6c-73fe-ac09-36d1b7201b44).
#[tokio::test]
async fn a_job_that_runs_for_no_user_is_never_refused_by_quota() {
    // Given: quota on in STOP_AND_CANCEL and a bucket that blocks several users
    let fixture = JobsFixture::start_with(quota::on(Some(STOP_AND_CANCEL))).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    for _ in 0..3 {
        quota::block(fixture.nats(), Uuid::now_v7()).await;
    }
    // Given: and an entry under the nil UUID, a key that names no user Jobs knows
    quota::block(fixture.nats(), Uuid::nil()).await;
    let mut service = quota::served(&fixture, "service-work").await;
    let mut below = quota::served(&fixture, "service-work-child").await;

    // When: a service creates a Job with its own Passport and no triggered_by
    let job = JobDeclaration::new(&service.runner_type);
    producer.declare(&job).await;
    // Then: it is accepted and dispatched
    events.expect_one(wire::FACT_QUEUED, job.job_id, LONG).await;
    let trigger = service.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&trigger), job.job_id);
    assert!(
        trigger["triggered_by"].is_null(),
        "the Job runs for no user: {trigger}"
    );
    service.start_applied(&fixture, &trigger).await;

    // When: its Run creates a child below it
    let child = quota::call_from(
        &fixture,
        &service,
        &trigger,
        &below.runner_type,
        "SYNC",
        None,
    )
    .await;
    // Then: the child is accepted and dispatched too
    events.expect_one(wire::FACT_QUEUED, child, LONG).await;
    let child_trigger = below.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&child_trigger), child);
    below.start_applied(&fixture, &child_trigger).await;

    // Then: a new entry blocking someone cancels neither of them
    quota::block(fixture.nats(), Uuid::now_v7()).await;
    service
        .expect_no_cancel_entry(runner::run_id(&trigger), QUIET)
        .await;
    below
        .expect_no_cancel_entry(runner::run_id(&child_trigger), QUIET)
        .await;
    for id in [job.job_id, child] {
        assert_eq!(
            gql::status_of(&fixture.gql(), fixture.admin(), id).await,
            "IN_PROGRESS"
        );
        assert_eq!(events.count_of(wire::FACT_CREATION_REJECTED, id), 0);
    }
    // Then: the nil UUID entry blocked nobody, and is named in the logs as such
    quota::eventually(LONG, "a warning names the key of the nil UUID", || async {
        let logs = fixture.logs();
        logs.contains("a blocked users key that names no user blocks nobody")
            && logs.contains(&quota::key_of(Uuid::nil()))
    })
    .await;
    fixture.shutdown().await;
}
