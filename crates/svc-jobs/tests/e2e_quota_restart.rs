//! Jobs 0.10 — quota enforcement on the Jobs that Jobs itself makes for a
//! blocked user: a restart Job, woken by a mail, and the successor of a manual
//! retry. Each meets the creation rule at its place in the Tree.

mod support;

use serde_json::{Value, json};
use support::db::Durable;
use support::directory;
use support::fixture::{JobsFixture, platform_admin, runner_access};
use support::gesture::{self, Mail, Work};
use support::producer::{JobDeclaration, Producer};
use support::quota::{self, QUOTA_EXHAUSTED, STOP_AND_CANCEL, STOP_NEW_JOBS, STOP_NEW_TOP_JOBS};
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

/// `restartable_now` of `agent`, as the Run `listing_run` lists its Tree and as
/// the administrators' directory of the Tree of `job` shows it.
async fn assert_restartable(
    fixture: &JobsFixture,
    runner: &FakeRunner<'_>,
    listing_run: Uuid,
    job: Uuid,
    agent: Uuid,
    expected: bool,
) {
    let listing = surface::list(fixture.nats(), runner, listing_run).await;
    assert_eq!(
        quota::restartable_in_listing(&listing, agent),
        json!(expected),
        "list_agents: restartable_now of {agent}: {listing}"
    );
    let tree = directory::listed(&directory::tree_agents(fixture, fixture.admin(), job).await);
    assert_eq!(
        directory::entry_of(&tree, agent, "agentId").map(|listed| listed["restartableNow"].clone()),
        Some(json!(expected)),
        "the Tree directory: restartableNow of {agent}: {tree:?}"
    );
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
    let (r_job, r_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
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

    // When: U becomes blocked
    quota::block(fixture.nats(), u).await;
    // Then: the listing of the Tree says R's agent cannot restart now and D's can, as
    // the restart Jobs themselves would be decided; the Tree directory says the same
    let c_run = runner::run_id(&c_trigger);
    assert_restartable(&fixture, &below, c_run, r_job, r.agent, false).await;
    assert_restartable(&fixture, &below, c_run, r_job, d.agent, true).await;

    // When: a mail goes to the finished agent of R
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
        let refused = quota::retry(&fixture, &passport, failing.job_id).await;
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
    // Then: R's agent is listed as restartable again
    assert_restartable(&fixture, &below, c_run, r_job, r.agent, true).await;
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
    let accepted = quota::retry(&fixture, fixture.admin(), failing.job_id).await;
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

const WAKES_OF_RUN: &str = "SELECT count(*) FROM restart_wakes WHERE run_id = $1";

/// Review S4: a mail rings an agent while its Run is started; its user becomes
/// blocked; the Run ends. The wake is due on the stored facts, and the restart
/// Job meets quota at its creation: it is refused like the restart of a
/// retired type.
#[tokio::test]
async fn a_mail_to_a_running_agent_whose_user_becomes_blocked_starts_no_restart_when_its_run_ends()
{
    // Given: quota on in STOP_NEW_TOP_JOBS, a Tree of U: a first Job R whose started
    // agent can restart, and a running child C that sends mail
    let fixture = JobsFixture::start_with(quota::on(Some(STOP_NEW_TOP_JOBS))).await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let u = Uuid::now_v7();
    let mut top = quota::served(&fixture, "wake-top").await;
    let mut below = quota::served(&fixture, "wake-below").await;
    let (_, r_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
    let r_agent = restartable(&fixture, &top, &r_trigger).await;
    quota::call_from(&fixture, &top, &r_trigger, &below.runner_type, "SYNC", None).await;
    let c_trigger = below.next_trigger(LONG).await;
    below.start_applied(&fixture, &c_trigger).await;
    let sender = quota::address_of(&fixture, &below, &c_trigger).await;
    let c_work = Work::of(&below, &c_trigger);

    // When: C mails R's agent while R's Run is started
    let outcome = mail(&fixture, &c_work, sender, r_agent).await;
    assert_eq!(outcome["success"], true, "{outcome}");
    assert_eq!(outcome["restartRefused"], json!([]), "{outcome}");
    // When: U becomes blocked, then R's Run completes without reading the mail
    quota::block(fixture.nats(), u).await;
    let r = finish(&durable, &top, &r_trigger, r_agent).await;

    // Then: no restart Job of R exists, the wake is dropped and the mail stays unread
    top.expect_no_trigger(QUIET).await;
    durable
        .await_count(WAKES_OF_RUN, r.run, 0, "the refused wake is dropped")
        .await;
    durable
        .assert_count(RESTARTS_OF_RUN, r.run, 0, "no restart Job of R exists")
        .await;
    durable
        .assert_count(
            UNREAD_AT,
            r.agent,
            1,
            "the mail stays unread at the address",
        )
        .await;
    durable.close().await;
    fixture.shutdown().await;
}

/// A FAILED child of U, retried by hand once U is blocked in `mode`: its view
/// and the outcome of the retry.
async fn manual_retry_of_a_failed_child(mode: &str) -> (Value, Value) {
    let fixture = JobsFixture::start_with(quota::on(Some(mode))).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let u = Uuid::now_v7();
    let mut top = quota::served(&fixture, "retry-child-top").await;
    let mut below = quota::served(&fixture, "retry-child-below").await;
    let (_, r_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
    let child =
        quota::call_from(&fixture, &top, &r_trigger, &below.runner_type, "SYNC", None).await;
    let c_trigger = below.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&c_trigger), child);
    below.start_applied(&fixture, &c_trigger).await;
    below
        .fail_run(&c_trigger, "PERMANENT", "provider_refused", None)
        .await;
    gql::wait_for_status(&fixture.gql(), fixture.admin(), child, "FAILED", LONG).await;
    quota::block(fixture.nats(), u).await;
    let view = gql::job_view(&fixture.gql(), fixture.admin(), child).await;
    let outcome = quota::retry(&fixture, fixture.admin(), child).await;
    fixture.shutdown().await;
    (view, outcome)
}

/// Review S4: the manual retry of a FAILED child follows the creation rule of a
/// child, in its affordance and in the command alike.
#[tokio::test]
async fn a_manual_retry_of_a_failed_child_is_accepted_in_stop_new_top_jobs_and_refused_in_stop_new_jobs()
 {
    // Given/When: a blocked user's FAILED child, retried in STOP_NEW_TOP_JOBS
    let (view, accepted) = manual_retry_of_a_failed_child(STOP_NEW_TOP_JOBS).await;
    // Then: the retry is afforded and accepted
    gql::assert_allowed(&view, "manual_retry");
    gql::expect_success(
        &accepted,
        "jobsManualRetryJob",
        "the manual retry of the child",
    );
    // Given/When: the same in STOP_NEW_JOBS
    let (view, refused) = manual_retry_of_a_failed_child(STOP_NEW_JOBS).await;
    // Then: the affordance and the command refuse it with quota_exhausted
    quota::assert_retry_blocked_for_quota(&view, "the child's view");
    assert_eq!(
        gql::mutation_error_reason(&refused, "a blocked user's retry of a child"),
        QUOTA_EXHAUSTED,
        "{refused}"
    );
}

const AFFORDANCE_EVENTS: &str = "SELECT count(*) FROM domain_events \
     WHERE event_type = 'JobAffordancesChanged' AND aggregate_id = $1";

/// Quota off stays inert on every path quota on reads: the listing, the
/// restart a mail wakes, and the manual retry with its affordance.
#[tokio::test]
async fn quota_off_an_entry_changes_no_listing_no_restart_and_no_retry() {
    // Given: quota off in a mode that would cancel, a bucket holding nothing yet, and a
    // Tree of U: a first Job R whose agent finished, a running child C that sends mail
    let fixture = JobsFixture::start_with(quota::settings("false", Some(STOP_AND_CANCEL))).await;
    quota::declare_bucket(fixture.nats()).await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let u = Uuid::now_v7();
    let mut top = quota::served(&fixture, "off-top").await;
    let mut below = quota::served(&fixture, "off-below").await;
    let (r_job, r_trigger) = quota::running_root(&fixture, &producer, &mut top, u).await;
    let r_agent = restartable(&fixture, &top, &r_trigger).await;
    quota::call_from(&fixture, &top, &r_trigger, &below.runner_type, "SYNC", None).await;
    let c_trigger = below.next_trigger(LONG).await;
    below.start_applied(&fixture, &c_trigger).await;
    let sender = quota::address_of(&fixture, &below, &c_trigger).await;
    let c_work = Work::of(&below, &c_trigger);
    let r = finish(&durable, &top, &r_trigger, r_agent).await;
    // Given: and a FAILED Job F of U with no parent
    let f = quota::failed_top(&fixture, &producer, &mut top, u).await;

    // When: an entry blocking U until tomorrow is written
    quota::block(fixture.nats(), u).await;

    // Then: R's agent is listed as restartable, by the runner listing and the directory
    let c_run = runner::run_id(&c_trigger);
    assert_restartable(&fixture, &below, c_run, r_job, r.agent, true).await;
    // Then: F's retry is afforded, and no view was told of a change
    gql::assert_allowed(
        &gql::job_view(&fixture.gql(), fixture.admin(), f).await,
        "manual_retry",
    );
    tokio::time::sleep(QUIET).await;
    durable
        .assert_count(AFFORDANCE_EVENTS, f, 0, "quota off announces nothing")
        .await;
    // Then: a mail restarts R's agent
    let outcome = mail(&fixture, &c_work, sender, r.agent).await;
    assert_eq!(outcome["restartRefused"], json!([]), "{outcome}");
    let restart = top.next_trigger(LONG).await;
    assert_eq!(
        restart["restart"]["restart_of_run_id"],
        json!(r.run.to_string()),
        "the restart Job of R is dispatched: {restart}"
    );
    // Then: and F's manual retry is accepted
    let accepted = quota::retry(&fixture, fixture.admin(), f).await;
    gql::expect_success(&accepted, "jobsManualRetryJob", "the manual retry of F");
    durable.close().await;
    fixture.shutdown().await;
}
