//! Jobs 0.10 — the affordances say what quota refuses. The manual retry of a
//! blocked user's FAILED Job is blocked `quota_exhausted` in every view, from
//! the decision the command takes, and the views that show it are told when
//! the entry is written, deleted, or the instant it names passes.

mod support;

use br_test_harness::SseSubscription;
use chrono::{TimeDelta, Utc};
use support::delta;
use support::fixture::JobsFixture;
use support::producer::Producer;
use support::quota::{self, QUOTA_EXHAUSTED, STOP_NEW_JOBS};
use support::{JOB_CHANGED, JOBS_CHANGED, LONG, SHORT, gql, stream, subs};
use uuid::Uuid;

const CHANGED: &str = "JobsJobAffordancesChangedEvent";

#[tokio::test]
async fn the_retry_of_a_blocked_user_s_failed_job_is_blocked_in_every_view_and_reopens_live() {
    // Given: quota on, a FAILED Job F of user U and a FAILED Job G of user V, both with no
    // parent, and an administrator watching F and the list of their runner type
    let fixture = JobsFixture::start_with(quota::on(Some(STOP_NEW_JOBS))).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let (u, v) = (Uuid::now_v7(), Uuid::now_v7());
    let mut runner = quota::served(&fixture, "afford").await;
    let f = quota::failed_top(&fixture, &producer, &mut runner, u).await;
    let g = quota::failed_top(&fixture, &producer, &mut runner, v).await;
    let mut detail =
        SseSubscription::open(fixture.url(), fixture.admin(), &subs::job_changed(f)).await;
    let mut listing = SseSubscription::open(
        fixture.url(),
        fixture.admin(),
        &subs::jobs_changed(&runner.runner_type),
    )
    .await;
    gql::assert_allowed(
        &stream::snapshot(&mut detail, JOB_CHANGED, SHORT).await,
        "manual_retry",
    );
    stream::snapshot(&mut listing, JOBS_CHANGED, SHORT).await;

    // When: an entry blocks U until tomorrow
    quota::block(fixture.nats(), u).await;

    // Then: the detail and the list of F are told, and show the retry blocked for quota
    let blocked = stream::await_delta(&mut detail, JOB_CHANGED, CHANGED, LONG).await;
    quota::assert_retry_blocked_for_quota(&blocked, "the live detail");
    let listed = stream::await_delta_of(&mut listing, JOBS_CHANGED, CHANGED, f, LONG).await;
    quota::assert_retry_blocked_for_quota(
        &delta::assert_upserted_summary(&listed, f, "FAILED"),
        "the live list",
    );
    // Then: a fresh read says the same, and so does the command
    quota::assert_retry_blocked_for_quota(
        &gql::job_view(&fixture.gql(), fixture.admin(), f).await,
        "the snapshot",
    );
    let refused = quota::retry(&fixture, fixture.admin(), f).await;
    assert_eq!(
        gql::mutation_error_reason(&refused, "the retry of a blocked user's Job"),
        QUOTA_EXHAUSTED
    );
    // Then: V's Job G is still afforded its retry
    gql::assert_allowed(
        &gql::job_view(&fixture.gql(), fixture.admin(), g).await,
        "manual_retry",
    );

    // When: U's entry is deleted
    quota::unblock(fixture.nats(), u).await;
    // Then: the detail is told that the retry is open again
    let reopened = stream::await_delta(&mut detail, JOB_CHANGED, CHANGED, LONG).await;
    gql::assert_allowed(&reopened, "manual_retry");

    // When: an entry blocks U for two seconds
    quota::block_until(fixture.nats(), u, Utc::now() + TimeDelta::seconds(2)).await;
    let blocked = stream::await_delta(&mut detail, JOB_CHANGED, CHANGED, LONG).await;
    quota::assert_retry_blocked_for_quota(&blocked, "the live detail, blocked again");
    // Then: once its instant passes, the entry still there, the detail is told again
    let ended = stream::await_delta(&mut detail, JOB_CHANGED, CHANGED, LONG).await;
    gql::assert_allowed(&ended, "manual_retry");
    assert!(
        quota::entry_of(fixture.nats(), u).await.is_some(),
        "the ended entry is still in the bucket"
    );
    // Then: and the retry is accepted
    let accepted = quota::retry(&fixture, fixture.admin(), f).await;
    gql::expect_success(&accepted, "jobsManualRetryJob", "the manual retry of F");
    fixture.shutdown().await;
}
