//! Jobs 0.10 — quota enforcement on the Jobs that Jobs itself makes for a
//! blocked user: a restart Job, woken by a mail, and the successor of a manual
//! retry. Each meets the creation rule at its place in the Tree.

mod support;

use serde_json::{Value, json};
use support::db::Durable;
use support::fixture::{JobsFixture, platform_admin, runner_access};
use support::gesture::{self, Mail, Work};
use support::producer::{JobDeclaration, Producer};
use support::quota::{self, QUOTA_EXHAUSTED, STOP_NEW_JOBS, STOP_NEW_TOP_JOBS};
use support::restart::{FINISHED_OF_RUN, RESTARTS_OF_RUN, UNREAD_AT, save_state};
use support::runner::{self, FakeRunner};
use support::surface::{self, Agent};
use support::{LONG, QUIET, gql};
use uuid::Uuid;

/// A finished, restartable agent: its Run, its address and the Work of it.
struct Finished {
    run: Uuid,
    agent: Uuid,
}

/// Registers one restartable agent on a started Run and saves its state.
async fn restartable(fixture: &JobsFixture, runner: &FakeRunner<'_>, trigger: &Value) -> Uuid {
    let agent = Agent::with_inbox();
    let address = agent.agent_id;
    let registered =
        surface::register(fixture.nats(), runner, runner::run_id(trigger), &[agent]).await;
    assert_eq!(registered["accepted"], true, "{registered}");
    save_state(fixture, &Work::of(runner, trigger), json!({ "turn": 1 })).await;
    address
}

/// Ends a Run with success and waits until its agent is finished.
async fn finish(
    durable: &Durable,
    runner: &FakeRunner<'_>,
    trigger: &Value,
    agent: Uuid,
) -> Finished {
    runner.complete_run(trigger).await;
    let run = runner::run_id(trigger);
    durable
        .await_count(
            FINISHED_OF_RUN,
            run,
            1,
            "the agent of the ended Run finishes",
        )
        .await;
    Finished { run, agent }
}

async fn mail(fixture: &JobsFixture, from: &Work, sender: Uuid, to: Uuid) -> Value {
    let sent = gesture::send_mail(
        &fixture.gql(),
        &runner_access(),
        from,
        &Mail::new(sender, &[to]),
    )
    .await;
    gesture::field(&sent, "jobsSendMail").clone()
}

fn assert_restart_refused_for_quota(outcome: &Value, address: Uuid) {
    assert_eq!(outcome["success"], true, "the mail is delivered: {outcome}");
    assert_eq!(
        outcome["restartRefused"],
        json!([{
            "address": address.to_string(),
            "reason": QUOTA_EXHAUSTED,
            "message": outcome["restartRefused"][0]["message"],
        }]),
        "the reply names the refused restart with quota_exhausted: {outcome}"
    );
    assert!(
        outcome["restartRefused"][0]["message"]
            .as_str()
            .is_some_and(|words| words.contains("quota")),
        "{outcome}"
    );
}

async fn retry(fixture: &JobsFixture, passport: &br_core_auth::Passport, failed: Uuid) -> Value {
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

/// Registry test "Restart and manual retry of a blocked user follow the
/// creation rule" (01a22327-c2f5-77ab-b5b8-a71971860bcc), in the default mode.
#[tokio::test]
async fn restart_and_manual_retry_of_a_blocked_user_follow_the_creation_rule() {
    // Given: quota on in STOP_NEW_TOP_JOBS and a Tree of user U: a first Job R (its
    // own parent) whose agent finished, a running child C that sends the mail, a child
    // D whose agent finished, and a FAILED Job F with no parent
    let fixture = JobsFixture::start_with(quota::on(Some(STOP_NEW_TOP_JOBS))).await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let u = Uuid::now_v7();
    let mut top = quota::served(&fixture, "restart-top").await;
    let mut below = quota::served(&fixture, "restart-below").await;
    let (_, r_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
    let r_agent = restartable(&fixture, &top, &r_trigger).await;
    quota::call_from(&fixture, &top, &r_trigger, &below.runner_type, "SYNC", None).await;
    let c_trigger = below.next_trigger(LONG).await;
    below.start_applied(&fixture, &c_trigger).await;
    let sender = quota::address_of(&fixture, &below, &c_trigger).await;
    let c_work = Work::of(&below, &c_trigger);
    quota::call_from(&fixture, &top, &r_trigger, &below.runner_type, "SYNC", None).await;
    let d_trigger = below.next_trigger(LONG).await;
    below.start_applied(&fixture, &d_trigger).await;
    let d_agent = restartable(&fixture, &below, &d_trigger).await;
    let d = finish(&durable, &below, &d_trigger, d_agent).await;
    let r = finish(&durable, &top, &r_trigger, r_agent).await;
    let failing = JobDeclaration::new(&top.runner_type)
        .triggered_by_user(u)
        .with_max_attempts(1);
    producer.declare(&failing).await;
    let f_trigger = top.next_trigger(LONG).await;
    top.start_applied(&fixture, &f_trigger).await;
    top.fail_run(&f_trigger, "PERMANENT", "provider_refused", None)
        .await;
    gql::wait_for_status(
        &fixture.gql(),
        fixture.admin(),
        failing.job_id,
        "FAILED",
        LONG,
    )
    .await;

    // When: U becomes blocked, and a mail goes to the finished agent of R
    quota::block(fixture.nats(), u).await;
    let outcome = mail(&fixture, &c_work, sender, r.agent).await;

    // Then: R's restart Job does not start; the mail stays unread; the reply names quota
    assert_restart_refused_for_quota(&outcome, r.agent);
    durable
        .assert_count(
            UNREAD_AT,
            r.agent,
            1,
            "the mail stays unread at the address",
        )
        .await;
    top.expect_no_trigger(QUIET).await;
    durable
        .assert_count(RESTARTS_OF_RUN, r.run, 0, "no restart Job of R exists")
        .await;

    // When: a mail goes to the finished agent of the child D
    let outcome = mail(&fixture, &c_work, sender, d.agent).await;
    // Then: D's agent restarts, as a child Job may in this mode
    assert_eq!(outcome["restartRefused"], json!([]), "{outcome}");
    let restart = below.next_trigger(LONG).await;
    assert_eq!(
        restart["restart"]["restart_of_run_id"],
        json!(d.run.to_string()),
        "the restart Job of D is dispatched: {restart}"
    );

    // When: an administrator, then another super user, retries F by hand
    for passport in [fixture.admin().clone(), platform_admin()] {
        let refused = retry(&fixture, &passport, failing.job_id).await;
        // Then: the retry is refused with quota_exhausted
        assert_eq!(
            gql::mutation_error_reason(&refused, "a blocked user's manual retry"),
            QUOTA_EXHAUSTED,
            "{refused}"
        );
        assert!(
            gql::mutation_error_params(&refused, "the quota refusal")["blockedUntil"].is_string()
        );
    }
    assert_eq!(
        gql::status_of(&fixture.gql(), fixture.admin(), failing.job_id).await,
        "FAILED"
    );

    // When: U's entry is deleted
    quota::unblock(fixture.nats(), u).await;
    // Then: a new mail restarts R's agent
    let outcome = mail(&fixture, &c_work, sender, r.agent).await;
    assert_eq!(outcome["restartRefused"], json!([]), "{outcome}");
    let restart = top.next_trigger(LONG).await;
    assert_eq!(
        restart["restart"]["restart_of_run_id"],
        json!(r.run.to_string()),
        "the restart Job of R is dispatched: {restart}"
    );
    // Then: and the manual retry is accepted
    let accepted = retry(&fixture, fixture.admin(), failing.job_id).await;
    gql::expect_success(&accepted, "jobsManualRetryJob", "the manual retry of F");
    durable.close().await;
    fixture.shutdown().await;
}

/// Registry test "Restart and manual retry of a blocked user follow the
/// creation rule" (01a22327-c2f5-77ab-b5b8-a71971860bcc): in STOP_NEW_JOBS the
/// restart of a child is refused too.
#[tokio::test]
async fn in_stop_new_jobs_the_restart_of_a_child_is_refused_too() {
    // Given: quota on in STOP_NEW_JOBS, a Tree of U with a running sender and a
    // child D whose agent finished
    let fixture = JobsFixture::start_with(quota::on(Some(STOP_NEW_JOBS))).await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let u = Uuid::now_v7();
    let mut top = quota::served(&fixture, "child-restart-top").await;
    let mut below = quota::served(&fixture, "child-restart-below").await;
    let (_, r_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
    let sender = quota::address_of(&fixture, &top, &r_trigger).await;
    let r_work = Work::of(&top, &r_trigger);
    quota::call_from(&fixture, &top, &r_trigger, &below.runner_type, "SYNC", None).await;
    let d_trigger = below.next_trigger(LONG).await;
    below.start_applied(&fixture, &d_trigger).await;
    let d_agent = restartable(&fixture, &below, &d_trigger).await;
    let d = finish(&durable, &below, &d_trigger, d_agent).await;

    // When: U becomes blocked, and a mail goes to D's finished agent
    quota::block(fixture.nats(), u).await;
    let outcome = mail(&fixture, &r_work, sender, d.agent).await;

    // Then: the child's restart is refused for quota, and the mail stays unread
    assert_restart_refused_for_quota(&outcome, d.agent);
    durable
        .assert_count(
            UNREAD_AT,
            d.agent,
            1,
            "the mail stays unread at the address",
        )
        .await;
    below.expect_no_trigger(QUIET).await;
    durable
        .assert_count(RESTARTS_OF_RUN, d.run, 0, "no restart Job of D exists")
        .await;
    durable.close().await;
    fixture.shutdown().await;
}
