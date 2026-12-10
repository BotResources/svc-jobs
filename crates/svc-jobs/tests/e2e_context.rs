//! Jobs 0.11: the context of a Job — given by its creator, inherited by its
//! children, handed to its runner with its work, erased with its content.

mod support;

use std::time::Duration;

use serde_json::{Value, json};
use support::claim;
use support::context::{
    await_v3, claim_v3_until_served, context_of, context_of_size, read_v3_triggers,
};
use support::db::Durable;
use support::events::EventLog;
use support::fixture::{JobsFixture, Knobs};
use support::gesture::Work;
use support::lineage::{create, live_runner, mail, started_with_agent};
use support::producer::{JobDeclaration, Producer};
use support::restart::{FINISHED_OF_RUN, save_state};
use support::runner::{self, FakeRunner};
use support::{LONG, QUIET, dispatch, docs, gql, wire};
use uuid::Uuid;

const CLAIM_WAIT: Duration = Duration::from_secs(4);

/// A first Job of `declaration`, created with job.create.v4 and `context`.
fn root_v4(declaration: &JobDeclaration, context: Value) -> Value {
    let mut body = declaration.payload("projects");
    body["context"] = context;
    body
}

/// A child created by the Run of `acting` with job.create.v4.
async fn child_v4(
    fixture: &JobsFixture,
    acting: &Work,
    runner_type: &str,
    parent: Uuid,
    context: Value,
) -> Uuid {
    let job = Uuid::now_v7();
    Producer::new(fixture.fabric(), "projects")
        .send_v4(
            wire::VERB_CREATE,
            json!({
                "job_id": job.to_string(),
                "runner_type": runner_type,
                "producer": "projects",
                "parent_job_id": parent.to_string(),
                "acting_run_id": acting.run_id.to_string(),
                "acting_instance_key": acting.instance_key,
                "mode": "SYNC",
                "context": context,
            }),
        )
        .await;
    job
}

/// A live instance of a fresh type whose triggers Jobs publishes in version 3.
async fn v3_runner<'a>(fixture: &'a JobsFixture, durable: &Durable, label: &str) -> FakeRunner<'a> {
    let mut runner = live_runner(fixture, label).await;
    read_v3_triggers(fixture.nats(), &mut runner).await;
    await_v3(durable, &runner.runner_type).await;
    runner
}

async fn rejection_reason(answers: &EventLog, job: Uuid) -> Value {
    answers
        .expect_one(wire::FACT_CREATION_REJECTED, job, LONG)
        .await
        .payload()["reason_code"]
        .clone()
}

#[tokio::test]
async fn the_context_of_a_first_job_reaches_its_runner_by_trigger_and_by_claim_of_version_3() {
    let fixture = JobsFixture::start().await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = v3_runner(&fixture, &durable, "ctx-root").await;

    // Given: a first Job created with job.create.v4 and a context
    let given = json!({ "tenant_id": "t-1", "case_id": "c-9" });
    let declared = JobDeclaration::new(&x.runner_type);
    producer
        .declare_payload_v4(root_v4(&declared, given.clone()))
        .await;
    // Then: its trigger of version 3 carries the context
    let trigger = x.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&trigger), declared.job_id);
    assert_eq!(trigger["version"], 3, "{trigger}");
    assert_eq!(trigger["context"], given, "{trigger}");
    assert!(
        trigger["passport"].is_object(),
        "the Passport rides beside it"
    );

    // Given: a first Job created with job.create.v3, which carries no context
    let bare = JobDeclaration::new(&x.runner_type);
    producer.declare_payload(bare.payload("projects")).await;
    // Then: it has an empty context, written in its trigger
    let empty = x.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&empty), bare.job_id);
    assert_eq!(empty["context"], json!({}), "{empty}");
    assert_eq!(context_of(&fixture, bare.job_id).await, json!({}));

    // Given: the type is switched to CLAIM and a Job with a context waits
    dispatch::switch_to_claim(&fixture.gql(), fixture.admin(), &x.runner_type).await;
    let claimed = JobDeclaration::new(&x.runner_type);
    producer
        .declare_payload_v4(root_v4(&claimed, json!({ "tenant_id": "t-2" })))
        .await;
    // Then: a claim of version 3 is served work of version 3 with the context
    let reply = claim_v3_until_served(fixture.nats(), &x, CLAIM_WAIT).await;
    assert_eq!(reply["run"]["version"], 3, "{reply}");
    assert_eq!(reply["run"]["job_id"], claimed.job_id.to_string());
    assert_eq!(reply["run"]["context"], json!({ "tenant_id": "t-2" }));

    durable.close().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_child_starts_with_the_context_of_its_parent_whatever_version_creates_it() {
    let fixture = JobsFixture::start().await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = v3_runner(&fixture, &durable, "ctx-parent").await;
    let mut y = v3_runner(&fixture, &durable, "ctx-child").await;
    let given = json!({ "tenant_id": "t-1" });

    let root = JobDeclaration::new(&x.runner_type);
    producer
        .declare_payload_v4(root_v4(&root, given.clone()))
        .await;
    let trigger = x.next_trigger(LONG).await;
    x.start_applied(&fixture, &trigger).await;
    let work = Work::of(&x, &trigger);

    // When: its Run creates a child with job.create.v3, and a producer one with job.create.v1
    let by_v3 = create(
        &fixture,
        &work,
        &y.runner_type,
        root.job_id,
        json!({ "mode": "SYNC" }),
    )
    .await;
    let by_v1 = Uuid::now_v7();
    producer
        .send_v1(
            wire::VERB_CREATE,
            json!({
                "job_id": by_v1.to_string(),
                "runner_type": y.runner_type,
                "producer": "projects",
                "parent_job_id": root.job_id.to_string(),
            }),
        )
        .await;

    // Then: both children hold the context of the parent, in their trigger and their admin view
    for _ in 0..2 {
        let handed = y.next_trigger(LONG).await;
        let child = runner::job_id(&handed);
        assert!(child == by_v3 || child == by_v1, "{handed}");
        assert_eq!(handed["context"], given, "{handed}");
    }
    for child in [by_v3, by_v1] {
        assert_eq!(context_of(&fixture, child).await, given);
    }
    assert_eq!(context_of(&fixture, root.job_id).await, given);

    durable.close().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_creator_adds_keys_and_a_grandchild_sees_them_all() {
    let fixture = JobsFixture::start().await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = v3_runner(&fixture, &durable, "ctx-top").await;
    let mut y = v3_runner(&fixture, &durable, "ctx-mid").await;
    let mut z = v3_runner(&fixture, &durable, "ctx-low").await;

    let root = JobDeclaration::new(&x.runner_type);
    producer
        .declare_payload_v4(root_v4(&root, json!({ "tenant_id": "t-1" })))
        .await;
    let top = x.next_trigger(LONG).await;
    x.start_applied(&fixture, &top).await;

    // When: the Run adds a key for its child, given again with the same value of a kept key
    let child = child_v4(
        &fixture,
        &Work::of(&x, &top),
        &y.runner_type,
        root.job_id,
        json!({ "case_id": "c-9", "tenant_id": "t-1" }),
    )
    .await;
    let mid = y.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&mid), child);
    let both = json!({ "tenant_id": "t-1", "case_id": "c-9" });
    assert_eq!(mid["context"], both, "{mid}");
    y.start_applied(&fixture, &mid).await;

    // Then: a grandchild created without a context sees every key
    let grandchild = create(
        &fixture,
        &Work::of(&y, &mid),
        &z.runner_type,
        child,
        json!({ "mode": "SYNC" }),
    )
    .await;
    let low = z.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&low), grandchild);
    assert_eq!(low["context"], both, "{low}");
    assert_eq!(
        context_of(&fixture, root.job_id).await,
        json!({ "tenant_id": "t-1" })
    );

    durable.close().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn another_value_for_a_key_of_the_parent_is_refused_context_conflict() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = v3_runner(&fixture, &durable, "ctx-conflict").await;

    let root = JobDeclaration::new(&x.runner_type);
    producer
        .declare_payload_v4(root_v4(&root, json!({ "tenant_id": "t-1" })))
        .await;
    let top = x.next_trigger(LONG).await;
    x.start_applied(&fixture, &top).await;
    let work = Work::of(&x, &top);

    let conflicting = child_v4(
        &fixture,
        &work,
        &x.runner_type,
        root.job_id,
        json!({ "tenant_id": "t-2" }),
    )
    .await;
    assert_eq!(
        rejection_reason(&answers, conflicting).await,
        "context_conflict"
    );
    durable
        .assert_count(support::db::JOBS_WITH_ID, conflicting, 0, "no Job")
        .await;

    let same = child_v4(
        &fixture,
        &work,
        &x.runner_type,
        root.job_id,
        json!({ "tenant_id": "t-1" }),
    )
    .await;
    answers.expect_one(wire::FACT_QUEUED, same, LONG).await;
    answers
        .expect_none(wire::FACT_CREATION_REJECTED, same, QUIET)
        .await;

    answers.stop().await;
    durable.close().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_context_out_of_its_rules_or_limits_is_refused_and_one_at_the_limits_is_accepted() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("ctx-limits");

    let refused = [
        (json!({ "Tenant": "t-1" }), "invalid_context"),
        (json!({ "tenant-id": "t-1" }), "invalid_context"),
        (json!({ "tenant_id": "" }), "invalid_context"),
        (json!({ "tenant_id": "a\nb" }), "invalid_context"),
        (json!({ "tenant_id": "v".repeat(257) }), "invalid_context"),
        (context_of_size(33, 200), "context_too_large"),
        (context_of_size(16, 4097), "context_too_large"),
    ];
    for (context, reason) in refused {
        let declared = JobDeclaration::new(&runner_type);
        producer
            .declare_payload_v4(root_v4(&declared, context.clone()))
            .await;
        assert_eq!(
            rejection_reason(&answers, declared.job_id).await,
            reason,
            "{context}"
        );
    }

    let at_the_limits = JobDeclaration::new(&runner_type);
    let full = context_of_size(32, 4096);
    producer
        .declare_payload_v4(root_v4(&at_the_limits, full.clone()))
        .await;
    answers
        .expect_one(wire::FACT_QUEUED, at_the_limits.job_id, LONG)
        .await;
    assert_eq!(context_of(&fixture, at_the_limits.job_id).await, full);

    answers.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_repeated_creation_with_another_context_is_a_conflict_and_an_identical_one_is_absorbed() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("ctx-repeat");
    let declared = JobDeclaration::new(&runner_type);

    producer
        .declare_payload_v4(root_v4(&declared, json!({ "tenant_id": "t-1" })))
        .await;
    answers
        .expect_one(wire::FACT_QUEUED, declared.job_id, LONG)
        .await;
    producer
        .declare_payload_v4(root_v4(&declared, json!({ "tenant_id": "t-1" })))
        .await;
    answers
        .expect_none(wire::FACT_CREATION_REJECTED, declared.job_id, QUIET)
        .await;

    producer
        .declare_payload_v4(root_v4(&declared, json!({ "tenant_id": "t-2" })))
        .await;
    assert_eq!(
        rejection_reason(&answers, declared.job_id).await,
        "id_reuse"
    );
    assert_eq!(
        context_of(&fixture, declared.job_id).await,
        json!({ "tenant_id": "t-1" })
    );

    answers.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_retry_a_manual_retry_and_a_restart_keep_the_context() {
    let fixture = JobsFixture::start().await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = v3_runner(&fixture, &durable, "ctx-again-x").await;
    let mut y = v3_runner(&fixture, &durable, "ctx-again-y").await;
    let given = json!({ "tenant_id": "t-1" });

    // An automatic retry
    let root = JobDeclaration::new(&x.runner_type).with_max_attempts(2);
    producer
        .declare_payload_v4(root_v4(&root, given.clone()))
        .await;
    let first = x.next_trigger(LONG).await;
    x.start_applied(&fixture, &first).await;
    x.fail_run(&first, "TRANSIENT", "provider_unavailable", Some(0))
        .await;
    let (retry, agent) = started_with_agent(&fixture, &mut x).await;
    assert_eq!(runner::attempt_number(&retry), 2);
    assert_eq!(retry["context"], given, "an automatic retry: {retry}");

    // A restart, woken by a mail to the finished agent of the retry
    let retry_work = Work::of(&x, &retry);
    create(
        &fixture,
        &retry_work,
        &y.runner_type,
        root.job_id,
        json!({ "mode": "SYNC" }),
    )
    .await;
    let (child, c1) = started_with_agent(&fixture, &mut y).await;
    save_state(&fixture, &retry_work, json!({ "turn": 1 })).await;
    x.complete_run(&retry).await;
    durable
        .await_count(FINISHED_OF_RUN, retry_work.run_id, 1, "the agent finished")
        .await;
    mail(&fixture, &Work::of(&y, &child), c1, agent).await;
    let restart = x.next_trigger(LONG).await;
    assert_ne!(runner::job_id(&restart), root.job_id);
    assert_eq!(restart["context"], given, "a restart: {restart}");

    // A manual retry of a failed Job
    let failing = JobDeclaration::new(&x.runner_type).with_max_attempts(1);
    producer
        .declare_payload_v4(root_v4(&failing, given.clone()))
        .await;
    let once = x.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&once), failing.job_id);
    x.start_applied(&fixture, &once).await;
    x.fail_run(&once, "PERMANENT", "bad_input", None).await;
    gql::wait_for_status(
        &fixture.gql(),
        fixture.admin(),
        failing.job_id,
        "FAILED",
        LONG,
    )
    .await;
    let failed = gql::job(&fixture.gql(), fixture.admin(), failing.job_id).await;
    let resolution = failed["resolution"]["id"]
        .as_str()
        .expect("a failed resolution");
    let successor = Uuid::now_v7();
    let retried = gql::manual_retry_job(
        &fixture.gql(),
        fixture.admin(),
        Uuid::now_v7(),
        failing.job_id,
        successor,
        Uuid::parse_str(resolution).expect("a resolution id"),
    )
    .await;
    assert!(retried["errors"].is_null(), "{retried}");
    let again = x.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&again), successor);
    assert_eq!(again["context"], given, "a manual retry: {again}");
    assert_eq!(context_of(&fixture, successor).await, given);

    durable.close().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn version_2_is_served_side_by_side_without_the_context() {
    let fixture = JobsFixture::start().await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = live_runner(&fixture, "ctx-v2").await;

    // Given: no consumer reads the version 3 triggers of the type
    let pushed = JobDeclaration::new(&x.runner_type);
    producer
        .declare_payload_v4(root_v4(&pushed, json!({ "tenant_id": "t-1" })))
        .await;
    // Then: Jobs publishes version 2, which carries no context
    let trigger = x.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&trigger), pushed.job_id);
    assert_eq!(trigger["version"], 2, "{trigger}");
    assert!(trigger.get("context").is_none(), "{trigger}");
    assert_eq!(
        context_of(&fixture, pushed.job_id).await,
        json!({ "tenant_id": "t-1" })
    );

    // And: a claim of version 2 is served work of version 2, without the context
    dispatch::switch_to_claim(&fixture.gql(), fixture.admin(), &x.runner_type).await;
    let claimed = JobDeclaration::new(&x.runner_type);
    producer
        .declare_payload_v4(root_v4(&claimed, json!({ "tenant_id": "t-2" })))
        .await;
    let served = claim::claim_until_served(
        fixture.nats(),
        &x,
        CLAIM_WAIT,
        LONG,
        "a claim of version 2 next to version 3",
    )
    .await;
    assert_eq!(runner::job_id(&served), claimed.job_id);
    assert!(served.get("context").is_none(), "{served}");

    fixture.shutdown().await;
}

#[tokio::test]
async fn a_version_2_trigger_left_once_version_3_is_read_is_withdrawn_and_its_job_triggered_again()
{
    let fixture = JobsFixture::start_with(Knobs {
        claim_reservation_seconds: 3,
        claim_max_wait_seconds: 2,
        backstop_interval_seconds: 1,
        ..Knobs::default()
    })
    .await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let mut x = live_runner(&fixture, "ctx-moved").await;
    let given = json!({ "tenant_id": "t-1" });

    // Given: a trigger of version 2 published and never taken
    let declared = JobDeclaration::new(&x.runner_type).with_max_attempts(2);
    producer
        .declare_payload_v4(root_v4(&declared, given.clone()))
        .await;
    let stranded = x.next_trigger(LONG).await;
    assert_eq!(stranded["version"], 2);
    let stranded_run = runner::run_id(&stranded);
    let attempts_before =
        gql::job(&fixture.gql(), fixture.admin(), declared.job_id).await["attemptCount"].clone();

    // When: a consumer of the version 3 triggers of the type appears
    read_v3_triggers(fixture.nats(), &mut x).await;
    await_v3(&durable, &x.runner_type).await;

    // Then: once the reservation delay has passed, the Job is triggered again in version 3
    let again = x.next_trigger(LONG).await;
    assert_eq!(runner::job_id(&again), declared.job_id);
    assert_ne!(runner::run_id(&again), stranded_run);
    assert_eq!(again["version"], 3);
    assert_eq!(again["context"], given);
    assert_eq!(
        runner::attempt_number(&again),
        runner::attempt_number(&stranded),
        "a withdrawn trigger costs no attempt"
    );
    // And: the run of version 2 is cancelled, reason trigger_stranded
    let response = fixture
        .gql()
        .query(
            fixture.admin(),
            docs::JOB_RUN_CANCELLATION,
            json!({ "id": declared.job_id.to_string() }),
        )
        .await;
    let job = gql::data_of(&response, "jobsJob")["job"].clone();
    let run = job["runs"]
        .as_array()
        .and_then(|runs| {
            runs.iter()
                .find(|run| run["id"] == json!(stranded_run.to_string()))
                .cloned()
        })
        .unwrap_or_else(|| panic!("the stranded run stays in the history: {job}"));
    assert_eq!(run["status"], "CANCELLED");
    assert_eq!(run["cancellationReason"], wire::REASON_TRIGGER_STRANDED);
    assert_eq!(job["attemptCount"], attempts_before);
    // And: the trigger of version 2 left the stream
    let mut v2 = FakeRunner::new(fixture.nats(), &x.runner_type, "instance-b");
    v2.expect_no_trigger(QUIET).await;

    durable.close().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn the_context_is_erased_with_the_content_of_its_job() {
    let fixture = JobsFixture::start_with(Knobs {
        cancelled_retention_days: Some("0".to_owned()),
        ..Knobs::default()
    })
    .await;
    let durable = Durable::open(&fixture.app_url()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("ctx-erase");
    let declared = JobDeclaration::new(&runner_type);
    producer
        .declare_payload_v4(root_v4(&declared, json!({ "tenant_id": "t-1" })))
        .await;
    gql::wait_for_status(
        &fixture.gql(),
        fixture.admin(),
        declared.job_id,
        "PENDING",
        LONG,
    )
    .await;
    assert_eq!(
        context_of(&fixture, declared.job_id).await,
        json!({ "tenant_id": "t-1" })
    );

    gql::cancel_job(
        &fixture.gql(),
        fixture.admin(),
        Uuid::now_v7(),
        declared.job_id,
    )
    .await;
    gql::wait_for_status(
        &fixture.gql(),
        fixture.admin(),
        declared.job_id,
        "CANCELLED",
        LONG,
    )
    .await;
    durable
        .await_count(
            "SELECT count(*) FROM jobs WHERE id = $1 AND content_erased_at IS NOT NULL",
            declared.job_id,
            1,
            "the content of the cancelled Job is erased",
        )
        .await;
    support::erasure::assert_request_data_erased(&fixture, &durable, declared.job_id, "the Job")
        .await;
    assert_eq!(context_of(&fixture, declared.job_id).await, json!({}));

    durable.close().await;
    fixture.shutdown().await;
}
