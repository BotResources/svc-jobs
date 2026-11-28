//! Jobs 0.10 — quota settings: what Jobs does at start with
//! `JOBS_QUOTA_ENABLED` and `JOBS_QUOTA_ENFORCEMENT`, and a deployment with
//! quota off.

mod support;

use support::events::EventLog;
use support::fixture::JobsFixture;
use support::producer::{JobDeclaration, Producer};
use support::quota::{self, STOP_AND_CANCEL, STOP_NEW_JOBS, STOP_NEW_TOP_JOBS};
use support::spawn::attempt_boot;
use support::{LONG, QUIET, gql, runner, wire};
use uuid::Uuid;

/// Registry test "Jobs refuses to start with an unknown mode or a missing
/// bucket" (01a22327-c6f0-7367-b267-4bb32e6b5b93).
#[tokio::test]
async fn jobs_refuses_to_start_with_an_unknown_mode_or_a_missing_bucket() {
    // Given: a deployment whose bus has no blocked users bucket yet
    let mut fixture = JobsFixture::start().await;
    fixture.stop_all().await;
    assert!(!quota::bucket_exists(fixture.nats()).await);

    // When: Jobs starts with quota on and a mode outside the three
    let unknown = attempt_boot(
        fixture.database(),
        &fixture.fabric().url(),
        &quota::settings("true", Some("STOP_EVERYTHING")),
    )
    .await;
    // Then: it does not start, and says which setting it refuses
    assert!(!unknown.outcome.is_ready(), "{:?}", unknown.outcome);
    assert!(
        unknown.logs.contains("JOBS_QUOTA_ENFORCEMENT"),
        "the refusal names the setting: {}",
        unknown.logs
    );

    // When: Jobs starts with quota on and no bucket
    let missing = attempt_boot(
        fixture.database(),
        &fixture.fabric().url(),
        &quota::settings("true", Some(STOP_NEW_JOBS)),
    )
    .await;
    // Then: it does not start, and names the absent bucket
    assert!(!missing.outcome.is_ready(), "{:?}", missing.outcome);
    assert!(
        missing.logs.contains(quota::BUCKET),
        "the refusal names the bucket: {}",
        missing.logs
    );

    // When: the bucket is declared and Jobs starts in each of the three modes
    quota::declare_bucket(fixture.nats()).await;
    for mode in [STOP_NEW_TOP_JOBS, STOP_NEW_JOBS, STOP_AND_CANCEL] {
        fixture
            .start_again(&quota::settings("true", Some(mode)))
            .await;
        // Then: it starts and publishes that mode, on
        quota::assert_published(fixture.fabric(), true, mode).await;
        fixture.stop_all().await;
    }
    fixture.shutdown().await;
}

/// Registry test "Quota off: the blocked users bucket changes nothing"
/// (01a22327-9606-7cc3-ae43-7c648895c1d6).
#[tokio::test]
async fn quota_off_the_blocked_users_bucket_changes_nothing() {
    // Given: Jobs started with quota off, a mode that would cancel, and no bucket
    let fixture = JobsFixture::start_with(quota::settings("false", Some(STOP_AND_CANCEL))).await;
    assert!(!quota::bucket_exists(fixture.nats()).await);
    quota::assert_published(fixture.fabric(), false, STOP_AND_CANCEL).await;
    let events = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let user = Uuid::now_v7();
    let mut caller = quota::served(&fixture, "quota-off").await;
    let mut called = quota::served(&fixture, "quota-off-called").await;
    let (running, running_trigger) =
        quota::running_root(&fixture, &producer, &mut caller, user).await;

    // When: a bucket is created and holds an entry blocking the user until tomorrow
    quota::declare_bucket(fixture.nats()).await;
    quota::block(fixture.nats(), user).await;

    // Then: a new Job with no parent for the user is accepted and dispatched
    let top = JobDeclaration::new(&caller.runner_type).triggered_by_user(user);
    producer.declare(&top).await;
    events.expect_one(wire::FACT_QUEUED, top.job_id, LONG).await;
    assert_eq!(runner::job_id(&caller.next_trigger(LONG).await), top.job_id);

    // Then: a child Job of the user, a runner call of the running Job, too
    let child = quota::call_from(
        &fixture,
        &caller,
        &running_trigger,
        &called.runner_type,
        "SYNC",
        None,
    )
    .await;
    events.expect_one(wire::FACT_QUEUED, child, LONG).await;
    assert_eq!(runner::job_id(&called.next_trigger(LONG).await), child);

    // Then: the running Job of the user is not cancelled, and nothing was refused
    caller
        .expect_no_cancel_entry(runner::run_id(&running_trigger), QUIET)
        .await;
    assert_eq!(
        gql::status_of(&fixture.gql(), fixture.admin(), running).await,
        "IN_PROGRESS"
    );
    for job in [top.job_id, child] {
        assert_eq!(events.count_of(wire::FACT_CREATION_REJECTED, job), 0);
    }
    quota::assert_published(fixture.fabric(), false, STOP_AND_CANCEL).await;
    fixture.shutdown().await;
}
