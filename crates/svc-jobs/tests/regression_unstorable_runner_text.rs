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

/// Past the largest PostgreSQL `interval` (its time part is 2^63 microseconds).
const BEYOND_POSTGRES_INTERVAL_SECONDS: i64 = 10_000_000_000_000;

/// The longest retry-after hint Jobs keeps: 366 days.
const RETRY_AFTER_CEILING_SECONDS: i64 = 366 * 86_400;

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
             {} frames unsettled after {} deliveries\nlogs:\n{}",
            infra::log_frames_unacknowledged(self.fixture.nats()).await,
            infra::log_deliveries(self.fixture.nats()).await,
            self.fixture.logs(),
        );
        messages
    }
}

/// The log durable settled every frame it was given at its first delivery: none is left
/// unsettled, and across a quiet window it delivered exactly the frames sent since `before` —
/// an immediate redelivery would have grown its delivery sequence past them.
async fn assert_log_frames_delivered_once(fixture: &JobsFixture, before: i64, sent: i64) {
    let settled = wait_until(LONG, || async {
        infra::log_frames_unacknowledged(fixture.nats()).await == 0
    })
    .await;
    assert!(
        settled,
        "every log frame is settled, none left to come back"
    );
    tokio::time::sleep(QUIET).await;
    let delivered = infra::log_deliveries(fixture.nats()).await - before;
    assert_eq!(
        delivered,
        sent,
        "each log frame was delivered once and never again\nlogs:\n{}",
        fixture.logs(),
    );
}

/// The status-side twin of `assert_log_frames_delivered_once`.
async fn assert_status_frames_delivered_once(fixture: &JobsFixture, before: i64, sent: i64) {
    let settled = wait_until(LONG, || async {
        infra::status_frames_unacknowledged(fixture.nats()).await == 0
    })
    .await;
    tokio::time::sleep(QUIET).await;
    let delivered = infra::status_deliveries(fixture.nats()).await - before;
    assert!(
        settled && delivered == sent,
        "each status frame is settled at its first delivery: {delivered} deliveries for {sent} \
         frames, settled: {settled}\nlogs:\n{}",
        fixture.logs(),
    );
}

#[tokio::test]
async fn a_log_line_holding_a_nul_is_kept_without_it_and_settled_once() {
    // Given: a Job in progress on a live Instance
    let fixture = JobsFixture::start().await;
    let run = live_run(&fixture, "nul-log").await;
    let before = infra::log_deliveries(fixture.nats()).await;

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

    // Then: each frame was settled at its first delivery; nothing comes back for ever
    assert_log_frames_delivered_once(&fixture, before, 2).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_failure_report_holding_a_nul_fails_the_run_and_reaches_the_owner_without_it() {
    // Given: a Job of one attempt in progress, watched by its owner's event log
    let fixture = JobsFixture::start().await;
    let events = EventLog::open(fixture.fabric()).await;
    let run = live_run(&fixture, "nul-failure").await;
    let before = infra::status_deliveries(fixture.nats()).await;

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
    assert_status_frames_delivered_once(&fixture, before, 1).await;

    // Then: the terminal fact is not lost — the Job fails, and its owner gets the report with
    // no NUL left: dropped from the values, marked U+FFFD in the key so it stays a key of its
    // own, and nothing else changed
    let failed = events.expect_one(wire::FACT_FAILED, run.job_id, LONG).await;
    let report = &failed.payload()["failure_report"];
    assert_eq!(report["reason_code"], json!("provider_refused"));
    assert_eq!(report["params"], json!({ "detail": WITHOUT_NUL }));
    assert_eq!(
        report["diagnostic"],
        json!({ "stderr": [WITHOUT_NUL], "exit\u{FFFD}code": 139 })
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
    let before = infra::log_deliveries(fixture.nats()).await;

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
    assert_log_frames_delivered_once(&fixture, before, 2).await;
    fixture.shutdown().await;
}

#[tokio::test]
async fn a_failure_whose_retry_hint_overflows_every_duration_is_stored_with_the_runners_reason() {
    // Given: two Jobs of one attempt in progress, on Instances of their own
    let fixture = JobsFixture::start().await;
    let client = fixture.gql();
    let beyond_interval = live_run(&fixture, "hint-interval").await;
    let beyond_duration = live_run(&fixture, "hint-duration").await;
    let before = infra::status_deliveries(fixture.nats()).await;

    // When: one runner asks to be retried later than a PostgreSQL interval reaches (about
    // 9.2e12 seconds, refused 22008 since the overflow checks of PostgreSQL 17 and their
    // back-patches), the other later than any duration reaches at all (`i64::MAX` seconds)
    for (run, hint) in [
        (&beyond_interval, BEYOND_POSTGRES_INTERVAL_SECONDS),
        (&beyond_duration, i64::MAX),
    ] {
        run.instance
            .fail_run(
                &run.trigger,
                "PERMANENT",
                "provider_quota_exhausted",
                Some(hint),
            )
            .await;
    }

    // Then: each failure fact is settled at its first delivery
    assert_status_frames_delivered_once(&fixture, before, 2).await;

    // Then: neither terminal fact is lost — each Job fails, its Run keeps the runner's reason,
    // and the hint is kept at the longest delay Jobs schedules a retry after
    for run in [&beyond_interval, &beyond_duration] {
        gql::wait_for_status(&client, fixture.admin(), run.job_id, "FAILED", LONG).await;
        let job = gql::job(&client, fixture.admin(), run.job_id).await;
        let report = &job["runs"][0]["failureReport"];
        assert_eq!(report["kind"], json!("PERMANENT"), "{job}");
        assert_eq!(
            report["reasonCode"],
            json!("provider_quota_exhausted"),
            "{job}"
        );
        assert_eq!(
            report["retryAfterSeconds"],
            json!(RETRY_AFTER_CEILING_SECONDS),
            "{job}"
        );
    }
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
