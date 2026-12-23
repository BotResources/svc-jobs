mod support;

use serde_json::json;
use support::events::EventLog;
use support::fixture::JobsFixture;
use support::producer::{JobDeclaration, Producer};
use support::{LONG, wire};

#[tokio::test]
async fn a_creation_naming_a_kept_payload_that_nobody_uploaded_is_refused() {
    let fixture = JobsFixture::start().await;
    let answers = EventLog::open_v2(fixture.fabric()).await;
    let producer = Producer::new(fixture.fabric(), "projects");
    let runner_type = wire::unique_runner_type("kept-creation");

    let never_uploaded = JobDeclaration::new(&runner_type);
    let mut body = never_uploaded.payload("projects");
    body["payload"] = json!({ "form": "KEPT" });
    producer.declare_payload(body).await;
    let refused = answers
        .expect_one(wire::FACT_CREATION_REJECTED, never_uploaded.job_id, LONG)
        .await;
    assert_eq!(refused.payload()["reason_code"], "payload_not_uploaded");

    fixture.shutdown().await;
}
