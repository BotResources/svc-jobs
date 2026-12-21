mod support;

use br_test_harness::{GraphqlClient, wait_until};
use reqwest::StatusCode;
use serde_json::{Value, json};
use support::events::EventLog;
use support::fixture::JobsFixture;
use support::producer::{JobDeclaration, Producer};
use support::runner::{self, FakeRunner};
use support::{LONG, QUIET, clock, gql, infra, wire};
use uuid::Uuid;

const DISCARDED_TOTAL: &str = "jobs_runner_facts_discarded_total";

/// A runner that copies a process's binary output into a log line sends U+0000 in the middle of
/// its text. PostgreSQL holds no such character in a `text` value nor in a `jsonb` string.
const WITH_NUL: &str = "segfault at 0x0\u{0}core dumped";
const WITHOUT_NUL: &str = "segfault at 0x0core dumped";

/// A timestamp the transport reads and PostgreSQL refuses (its range starts in 4713 BC): a data
/// error of the database that no redelivery can ever change.
const BEFORE_POSTGRES_TIME: &str = "-5000-01-01T00:00:00Z";

struct LiveRun<'a> {
    fixture: &'a JobsFixture,
    instance: FakeRunner<'a>,
    trigger: Value,
    job_id: Uuid,
}

async fn live_run<'a>(fixture: &'a JobsFixture, prefix: &str) -> LiveRun<'a> {
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type(prefix);
    let mut instance = FakeRunner::new(fixture.nats(), &runner_type, "instance-a");
    instance.connect().await;
    let declaration = JobDeclaration::new(&runner_type).with_max_attempts(1);
    let job_id = declaration.job_id;
    producer.declare(&declaration).await;
    let trigger = instance.next_trigger(LONG).await;
    instance.start_run(&trigger).await;
    gql::wait_for_status(&fixture.gql(), fixture.admin(), job_id, "IN_PROGRESS", LONG).await;
    LiveRun {
        fixture,
        instance,
        trigger,
        job_id,
    }
}

impl LiveRun<'_> {
    async fn messages(&self) -> Vec<String> {
        gql::logs_of(&self.fixture.gql(), self.fixture.admin(), self.job_id)
            .await
            .iter()
            .map(|line| line["message"].as_str().unwrap_or_default().to_owned())
            .collect()
    }

    async fn await_messages(&self, count: usize) -> Vec<String> {
        let reached = wait_until(LONG, || async { self.messages().await.len() >= count }).await;
        let messages = self.messages().await;
        assert!(
            reached,
            "the log of the Job never held {count} lines: {messages:?}; the log consumer holds \
             {} frames, {} of them redelivered\nlogs:\n{}",
            infra::log_frames_unacknowledged(self.fixture.nats()).await,
            infra::log_frames_redelivered(self.fixture.nats()).await,
            self.fixture.logs(),
        );
        messages
    }
}

async fn assert_log_consumer_settled(fixture: &JobsFixture) {
    let settled = wait_until(QUIET, || async {
        infra::log_frames_unacknowledged(fixture.nats()).await == 0
    })
    .await;
    assert!(
        settled,
        "every log frame is settled, none left to come back"
    );
    assert_eq!(
        infra::log_frames_redelivered(fixture.nats()).await,
        0,
        "no log frame is waiting for a redelivery\nlogs:\n{}",
        fixture.logs(),
    );
}

#[tokio::test]
async fn a_log_line_holding_a_nul_is_kept_without_it_and_settled_once() {
    // Given: a Job in progress on a live Instance
    let fixture = JobsFixture::start().await;
    let run = live_run(&fixture, "nul-log").await;

    // When: the runner logs a line holding a NUL, then a plain one
    run.instance
        .log_line(&run.trigger, None, "ERROR", WITH_NUL)
        .await;
    run.instance
        .log_line(&run.trigger, None, "INFO", "the runner goes on")
        .await;

    // Then: both lines are in the log of the Job, the first one without its NUL — the only
    // character of it that PostgreSQL cannot hold and that nobody reading the log could see
    let messages = run.await_messages(2).await;
    assert_eq!(messages, vec![WITHOUT_NUL, "the runner goes on"]);

    // Then: the frame was settled at its first delivery; nothing comes back for ever
    assert_log_consumer_settled(&fixture).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_failure_report_holding_a_nul_fails_the_run_and_reaches_the_owner_without_it() {
    // Given: a Job of one attempt in progress, watched by its owner's event log
    let fixture = JobsFixture::start().await;
    let events = EventLog::open(fixture.fabric()).await;
    let run = live_run(&fixture, "nul-failure").await;
    let redelivered_before = infra::status_frames_redelivered(fixture.nats()).await;

    // When: the runner reports the Run failed with a diagnostic and parameters holding a NUL,
    // in a value and in a key
    run.instance
        .publish_status(
            wire::FACT_FAILED,
            json!({
                "run_id": runner::run_id(&run.trigger).to_string(),
                "job_id": run.job_id.to_string(),
                "occurred_at": clock::now_rfc3339(),
                "report": {
                    "kind": "PERMANENT",
                    "reason_code": "provider_refused",
                    "params": { "detail": WITH_NUL },
                    "diagnostic": { "stderr": [WITH_NUL], "exit\u{0}code": 139 },
                },
            }),
        )
        .await;

    // Then: the status frame is settled at its first delivery
    let settled = wait_until(LONG, || async {
        infra::status_frames_unacknowledged(fixture.nats()).await == 0
    })
    .await;
    let redelivered = infra::status_frames_redelivered(fixture.nats()).await;
    assert!(
        settled && redelivered == redelivered_before,
        "the failure fact is settled once, not redelivered ({redelivered} frames redelivered)\n\
         logs:\n{}",
        fixture.logs(),
    );

    // Then: the terminal fact is not lost — the Job fails, and its owner gets the report with
    // every NUL removed and nothing else changed
    let failed = events.expect_one(wire::FACT_FAILED, run.job_id, LONG).await;
    let report = &failed.payload()["failure_report"];
    assert_eq!(report["reason_code"], json!("provider_refused"));
    assert_eq!(report["params"], json!({ "detail": WITHOUT_NUL }));
    assert_eq!(
        report["diagnostic"],
        json!({ "stderr": [WITHOUT_NUL], "exitcode": 139 })
    );
    gql::wait_for_status(&fixture.gql(), fixture.admin(), run.job_id, "FAILED", LONG).await;

    events.stop().await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_log_line_the_database_refuses_as_data_is_discarded_once_and_counted() {
    // Given: a Job in progress on a live Instance, and no log frame dropped yet
    let fixture = JobsFixture::start().await;
    let client = fixture.gql();
    let run = live_run(&fixture, "unstorable-log").await;
    assert_eq!(discarded_log_frames(&client).await, Vec::<f64>::new());

    // When: the runner logs a line stamped at a time PostgreSQL cannot hold, then a plain one
    run.instance
        .log_line_at(
            &run.trigger,
            None,
            "INFO",
            "a clock gone wrong",
            BEFORE_POSTGRES_TIME.to_owned(),
        )
        .await;
    run.instance
        .log_line(&run.trigger, None, "INFO", "the runner goes on")
        .await;

    // Then: the refused line is dropped at its first delivery and counted; the stream goes on
    let messages = run.await_messages(1).await;
    assert_eq!(messages, vec!["the runner goes on"]);
    let counted = wait_until(QUIET, || async {
        discarded_log_frames(&client).await == vec![1.0]
    })
    .await;
    assert!(
        counted,
        "a log line the database refuses as data is a permanent refusal, counted once: {:?}\n\
         logs:\n{}",
        discarded_log_frames(&client).await,
        fixture.logs(),
    );
    assert_log_consumer_settled(&fixture).await;
    fixture.shutdown().await;
}

async fn discarded_log_frames(gql: &GraphqlClient) -> Vec<f64> {
    let (status, body) = gql.get_raw("/metrics").await;
    assert_eq!(status, StatusCode::OK, "/metrics must answer");
    body.lines()
        .filter(|line| line.starts_with(DISCARDED_TOTAL) && line.contains("fact=\"log\""))
        .map(|line| {
            line.rsplit(' ')
                .next()
                .and_then(|value| value.parse::<f64>().ok())
                .unwrap_or_else(|| panic!("a counter line ends in its value: {line}"))
        })
        .collect()
}
