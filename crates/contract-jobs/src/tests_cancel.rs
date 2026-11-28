use serde_json::json;
use uuid::Uuid;

use crate::reason::Reason;
use crate::runner::{CANCEL_CAUSE_QUOTA_EXHAUSTED, CancelCause, CancelRun, WIRE_VERSION};

#[test]
fn a_cancel_entry_without_a_cause_is_written_as_in_version_1() {
    let run_id = Uuid::now_v7();
    let entry = CancelRun {
        version: WIRE_VERSION,
        run_id,
        cause: None,
    };
    assert_eq!(
        serde_json::to_value(&entry).unwrap(),
        json!({ "version": 1, "run_id": run_id })
    );
}

#[test]
fn a_quota_cancel_entry_carries_the_cause_quota_exhausted() {
    let run_id = Uuid::now_v7();
    let entry = CancelRun {
        version: WIRE_VERSION,
        run_id,
        cause: Some(CancelCause::QuotaExhausted.into()),
    };
    assert_eq!(
        serde_json::to_value(&entry).unwrap(),
        json!({ "version": 1, "run_id": run_id, "cause": "QUOTA_EXHAUSTED" })
    );
    assert_eq!(
        CancelCause::QuotaExhausted.as_str(),
        CANCEL_CAUSE_QUOTA_EXHAUSTED
    );
    let read: CancelRun = serde_json::from_value(serde_json::to_value(&entry).unwrap()).unwrap();
    assert_eq!(read, entry);
    assert_eq!(
        read.cause.unwrap().known(),
        Some(&CancelCause::QuotaExhausted)
    );
}

#[test]
fn a_version_1_entry_without_the_field_still_reads() {
    let run_id = Uuid::now_v7();
    let read: CancelRun =
        serde_json::from_value(json!({ "version": 1, "run_id": run_id })).unwrap();
    assert_eq!(read.run_id, run_id);
    assert_eq!(read.cause, None);
    let read: CancelRun = serde_json::from_value(json!({ "run_id": run_id })).unwrap();
    assert_eq!(read.version, WIRE_VERSION);
}

#[test]
fn a_cause_outside_the_set_keeps_the_entry_readable_and_is_never_read_as_quota() {
    let run_id = Uuid::now_v7();
    let read: CancelRun =
        serde_json::from_value(json!({ "version": 1, "run_id": run_id, "cause": "OPERATOR" }))
            .unwrap();
    assert_eq!(read.cause, Some(Reason::Unknown("OPERATOR".to_owned())));
    assert_eq!(read.cause.unwrap().known(), None);
}

#[test]
fn the_constructors_build_the_entries_written_field_by_field() {
    let run_id = Uuid::now_v7();
    assert_eq!(
        CancelRun::new(run_id),
        CancelRun {
            version: WIRE_VERSION,
            run_id,
            cause: None,
        }
    );
    assert_eq!(
        CancelRun::with_cause(run_id, CancelCause::QuotaExhausted),
        CancelRun {
            version: WIRE_VERSION,
            run_id,
            cause: Some(CancelCause::QuotaExhausted.into()),
        }
    );
}
