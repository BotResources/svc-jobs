use chrono::TimeZone;
use serde_json::json;

use super::*;

#[test]
fn the_bucket_and_the_enforcement_key_are_the_declared_offers() {
    assert_eq!(QUOTA_BLOCKED_BUCKET, "JOBS_QUOTA_BLOCKED");
    assert_eq!(QUOTA_ENFORCEMENT_KEY, "jobs.quota_enforcement");
    assert_eq!(QUOTA_ENFORCEMENT_KEY, crate::KV_JOBS_QUOTA_ENFORCEMENT);
}

#[test]
fn the_key_of_a_blocked_user_is_the_lowercase_hyphenated_user_id() {
    let user_id = Uuid::parse_str("01A22327-9606-7CC3-AE43-7C648895C1D6").unwrap();
    assert_eq!(
        quota_blocked_key(user_id),
        "01a22327-9606-7cc3-ae43-7c648895c1d6"
    );
    assert_eq!(
        quota_blocked_user("01a22327-9606-7cc3-ae43-7c648895c1d6"),
        Some(user_id)
    );
}

#[test]
fn a_key_in_another_form_names_no_user() {
    for key in [
        "01A22327-9606-7CC3-AE43-7C648895C1D6",
        "01a2232796067cc3ae437c648895c1d6",
        "{01a22327-9606-7cc3-ae43-7c648895c1d6}",
        "urn:uuid:01a22327-9606-7cc3-ae43-7c648895c1d6",
        "someone",
        "",
    ] {
        assert_eq!(quota_blocked_user(key), None, "{key}");
    }
}

#[test]
fn a_block_names_its_version_and_its_instant() {
    let block = QuotaBlock {
        version: 1,
        blocked_until: Utc.with_ymd_and_hms(2026, 12, 3, 7, 0, 0).unwrap(),
    };
    assert_eq!(
        serde_json::to_value(block).unwrap(),
        json!({ "version": 1, "blocked_until": "2026-12-03T07:00:00Z" })
    );
}

#[test]
fn a_block_without_a_version_reads_as_version_1_and_any_offset_is_read() {
    let block: QuotaBlock =
        serde_json::from_value(json!({ "blocked_until": "2026-12-03T03:00:00-04:00" })).unwrap();
    assert_eq!(block.version, 1);
    assert_eq!(
        block.blocked_until,
        Utc.with_ymd_and_hms(2026, 12, 3, 7, 0, 0).unwrap()
    );
}

#[test]
fn a_block_without_an_instant_does_not_read() {
    assert!(serde_json::from_value::<QuotaBlock>(json!({ "version": 1 })).is_err());
    assert!(
        serde_json::from_value::<QuotaBlock>(json!({ "version": 1, "blocked_until": "soon" }))
            .is_err()
    );
}

#[test]
fn every_mode_is_written_as_its_published_code_and_nothing_else_parses() {
    assert_eq!(
        QuotaEnforcementMode::ALL.map(QuotaEnforcementMode::as_str),
        ["STOP_NEW_TOP_JOBS", "STOP_NEW_JOBS", "STOP_AND_CANCEL"]
    );
    for mode in QuotaEnforcementMode::ALL {
        let written = serde_json::to_value(mode).unwrap();
        assert_eq!(written, json!(mode.as_str()));
        assert_eq!(
            serde_json::from_value::<QuotaEnforcementMode>(written).unwrap(),
            mode
        );
        assert_eq!(QuotaEnforcementMode::from_code(mode.as_str()), Some(mode));
    }
    for other in ["stop_new_jobs", "STOP", "STOP_ALL", ""] {
        assert_eq!(QuotaEnforcementMode::from_code(other), None);
        assert!(serde_json::from_value::<QuotaEnforcementMode>(json!(other)).is_err());
    }
}

#[test]
fn the_enforcement_names_its_version_whether_it_is_on_and_its_mode() {
    let enforcement = QuotaEnforcement {
        version: 1,
        enabled: true,
        mode: QuotaEnforcementMode::StopAndCancel,
    };
    assert_eq!(
        serde_json::to_value(enforcement).unwrap(),
        json!({ "version": 1, "enabled": true, "mode": "STOP_AND_CANCEL" })
    );
    let read: QuotaEnforcement =
        serde_json::from_value(json!({ "enabled": false, "mode": "STOP_NEW_TOP_JOBS" })).unwrap();
    assert_eq!(read.version, 1);
    assert!(!read.enabled);
    assert_eq!(read.mode, QuotaEnforcementMode::StopNewTopJobs);
}

#[test]
fn the_quota_formats_have_their_own_version_and_read_a_missing_one_as_it() {
    assert_eq!(QUOTA_WIRE_VERSION, 1);
    let block: QuotaBlock =
        serde_json::from_value(json!({ "blocked_until": "2026-12-03T07:00:00Z" })).unwrap();
    assert_eq!(block.version, QUOTA_WIRE_VERSION);
    let enforcement: QuotaEnforcement =
        serde_json::from_value(json!({ "enabled": false, "mode": "STOP_NEW_JOBS" })).unwrap();
    assert_eq!(enforcement.version, QUOTA_WIRE_VERSION);
}
