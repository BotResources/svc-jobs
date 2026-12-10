use super::*;
use serde_json::json;
use uuid::Uuid;

fn trigger_v2(with_passport: bool) -> serde_json::Value {
    let mut wire = json!({
        "run_id": Uuid::now_v7(),
        "job_id": Uuid::now_v7(),
        "attempt": 1,
        "parent_job_id": Uuid::now_v7(),
        "initial_job_id": Uuid::now_v7(),
    });
    if with_passport {
        wire["passport"] = json!({ "kind": "service" });
    }
    wire
}

#[test]
fn a_v2_claim_reads_a_missing_version_as_2_and_a_v1_claim_as_1() {
    let wire = json!({ "instance_key": "pod-7", "claim_id": Uuid::now_v7(), "wait_ms": 10 });
    let v2: runner::ClaimV2 = serde_json::from_value(wire.clone()).unwrap();
    let v1: runner::Claim = serde_json::from_value(wire).unwrap();
    assert_eq!(v2.version, runner::WIRE_VERSION_V2);
    assert_eq!(v1.version, runner::WIRE_VERSION);
}

#[test]
fn a_v2_trigger_without_a_passport_does_not_parse_and_one_with_it_does() {
    assert!(serde_json::from_value::<runner::TriggerV2>(trigger_v2(false)).is_err());
    let parsed: runner::TriggerV2 = serde_json::from_value(trigger_v2(true)).unwrap();
    assert_eq!(parsed.passport, json!({ "kind": "service" }));
}

#[test]
fn a_v2_claim_reply_serving_a_run_without_a_passport_does_not_parse() {
    let without = json!({ "version": 2, "run": trigger_v2(false) });
    assert!(serde_json::from_value::<runner::ClaimReplyV2>(without).is_err());
    let with = json!({ "version": 2, "run": trigger_v2(true) });
    assert!(serde_json::from_value::<runner::ClaimReplyV2>(with).is_ok());
}

#[test]
fn a_surface_refusal_outside_the_closed_set_of_thirteen_keeps_its_word() {
    let known = [
        "run_unknown",
        "run_not_started",
        "run_ended",
        "run_removed",
        "instance_mismatch",
        "agent_id_in_other_tree",
        "agent_id_not_finished",
        "item_not_yours",
        "malformed",
        "instance_unknown",
        "run_held",
        "run_reserved_elsewhere",
        "run_not_pending",
    ];
    for word in known {
        let reply: runner_surface::SurfaceReply =
            serde_json::from_value(json!({ "version": 1, "accepted": false, "reason": word }))
                .unwrap();
        assert!(reply.reason.as_ref().unwrap().known().is_some(), "{word}");
    }
    for word in ["job_not_of_run", "something_new"] {
        let reply: runner_surface::SurfaceReply =
            serde_json::from_value(json!({ "version": 1, "accepted": false, "reason": word }))
                .unwrap();
        assert_eq!(reply.reason, Some(reason::Reason::Unknown(word.to_owned())));
        assert_eq!(serde_json::to_value(&reply).unwrap()["reason"], word);
        let listing: runner_surface::ListAgentsReply =
            serde_json::from_value(json!({ "version": 1, "accepted": false, "reason": word }))
                .unwrap();
        assert_eq!(
            listing.reason,
            Some(reason::Reason::Unknown(word.to_owned()))
        );
    }
}

#[test]
fn a_v2_claim_refusal_outside_the_set_keeps_its_word_while_v1_refuses_to_parse_it() {
    let wire = json!({ "version": 2, "reason": "overloaded" });
    let v2: runner::ClaimReplyV2 = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(
        v2.reason,
        Some(reason::Reason::Unknown("overloaded".to_owned()))
    );
    assert!(serde_json::from_value::<runner::ClaimReply>(wire).is_err());
}

fn trigger_v3(context: Option<serde_json::Value>) -> serde_json::Value {
    let mut wire = trigger_v2(true);
    wire["version"] = json!(3);
    if let Some(context) = context {
        wire["context"] = context;
    }
    wire
}

#[test]
fn a_v3_claim_reads_a_missing_version_as_3() {
    let wire = json!({ "instance_key": "pod-7", "claim_id": Uuid::now_v7(), "wait_ms": 10 });
    let v3: runner::ClaimV3 = serde_json::from_value(wire).unwrap();
    assert_eq!(v3.version, runner::WIRE_VERSION_V3);
}

#[test]
fn a_v3_trigger_carries_its_context_and_reads_a_missing_one_as_empty() {
    let parsed: runner::TriggerV3 =
        serde_json::from_value(trigger_v3(Some(json!({ "tenant_id": "t-1" })))).unwrap();
    assert_eq!(
        parsed.context.get("tenant_id").map(String::as_str),
        Some("t-1")
    );
    let bare: runner::TriggerV3 = serde_json::from_value(trigger_v3(None)).unwrap();
    assert!(bare.context.is_empty());
    let written = serde_json::to_value(&bare).unwrap();
    assert_eq!(written["context"], json!({}));
}

#[test]
fn a_v3_trigger_without_a_passport_does_not_parse() {
    let mut wire = trigger_v3(None);
    wire.as_object_mut().unwrap().remove("passport");
    assert!(serde_json::from_value::<runner::TriggerV3>(wire).is_err());
}

#[test]
fn the_v2_form_of_a_v3_trigger_is_the_same_work_without_the_context() {
    let v3: runner::TriggerV3 =
        serde_json::from_value(trigger_v3(Some(json!({ "tenant_id": "t-1" })))).unwrap();
    let v2 = v3.without_context();
    assert_eq!(v2.version, runner::WIRE_VERSION_V2);
    let written = serde_json::to_value(&v2).unwrap();
    assert!(written.get("context").is_none());
    assert_eq!(v2.run_id, v3.run_id);
    assert_eq!(v2.passport, v3.passport);
}

#[test]
fn a_v3_claim_reply_has_version_3_in_every_form() {
    let run: runner::TriggerV3 = serde_json::from_value(trigger_v3(None)).unwrap();
    for reply in [
        runner::ClaimReplyV3::served(run),
        runner::ClaimReplyV3::empty(),
        runner::ClaimReplyV3::refused(runner::ClaimRefusal::NotClaimMode),
        runner::ClaimReplyV3::busy(5),
    ] {
        assert_eq!(reply.version, runner::WIRE_VERSION_V3);
    }
}

#[test]
fn a_v4_creation_is_a_v3_creation_with_a_context_at_the_same_level() {
    let job_id = Uuid::now_v7();
    let wire = json!({
        "job_id": job_id,
        "runner_type": "analyst",
        "producer": "front",
        "context": { "tenant_id": "t-1" },
    });
    let parsed: command_v4::CreateJobV4 = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(parsed.declaration.job_id, job_id);
    assert_eq!(
        parsed
            .context
            .as_ref()
            .and_then(|context| context.get("tenant_id"))
            .map(String::as_str),
        Some("t-1")
    );
    let written = serde_json::to_value(&parsed).unwrap();
    assert_eq!(written["context"], wire["context"]);
    assert_eq!(written["runner_type"], json!("analyst"));
    let bare: command_v4::CreateJobV4 = serde_json::from_value(json!({
        "job_id": job_id, "runner_type": "analyst", "producer": "front"
    }))
    .unwrap();
    assert!(bare.context.is_none());
    assert!(
        serde_json::to_value(&bare)
            .unwrap()
            .get("context")
            .is_none()
    );
}
