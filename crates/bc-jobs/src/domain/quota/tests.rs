use chrono::TimeDelta;
use serde_json::json;

use super::*;
use crate::error::JobsError;
use crate::fixtures::{job_id, ts, user};

const NOW: i64 = 100;

fn blocked_until(seconds: i64) -> QuotaStanding {
    QuotaStanding::Listed {
        blocked_until: ts(seconds),
    }
}

#[test]
fn a_user_is_blocked_only_while_the_instant_of_their_entry_is_later_than_now() {
    // Given: entries ending after, at and before now, no entry, and an unreadable one
    // When: each is read at now
    // Then: only the entry that ends later blocks, until its instant
    assert_eq!(
        blocked_until(NOW + 1).blocked_at(ts(NOW)),
        Some(ts(NOW + 1))
    );
    assert_eq!(blocked_until(NOW).blocked_at(ts(NOW)), None);
    assert_eq!(blocked_until(NOW - 60).blocked_at(ts(NOW)), None);
    assert_eq!(QuotaStanding::Unlisted.blocked_at(ts(NOW)), None);
    assert_eq!(QuotaStanding::Unreadable.blocked_at(ts(NOW)), None);
}

#[test]
fn each_mode_refuses_its_places_for_a_blocked_user() {
    // Given: a blocked user and each of the three modes, quota on
    let runs_for = user();
    for (mode, top, child) in [
        (QuotaMode::StopNewTopJobs, true, false),
        (QuotaMode::StopNewJobs, true, true),
        (QuotaMode::StopAndCancel, true, true),
    ] {
        // When: the places refused to that user are decided
        let refused = QuotaEnforcement::on(mode).refused_places(
            Some(&runs_for),
            blocked_until(NOW + 3_600),
            ts(NOW),
        );
        // Then: a Job with no parent is always refused; a child only past the first mode
        assert_eq!(refused.refuses(TreePlace::Top), top, "{mode:?} top");
        assert_eq!(refused.refuses(TreePlace::Child), child, "{mode:?} child");
    }
}

#[test]
fn a_refusal_names_quota_exhausted_and_the_instant_the_block_ends() {
    // Given: a blocked user in the default mode
    let refused = QuotaEnforcement::on(QuotaMode::DEFAULT).refused_places(
        Some(&user()),
        blocked_until(NOW + 3_600),
        ts(NOW),
    );
    // When: a top Job and a child Job are guarded
    let top = refused.guard_admits(TreePlace::Top);
    let child = refused.guard_admits(TreePlace::Child);
    // Then: the top one is refused with the stable code and its instant; the child goes
    let error = top.unwrap_err();
    assert_eq!(error.code(), "quota_exhausted");
    assert_eq!(
        error,
        JobsError::QuotaExhausted {
            blocked_until: ts(NOW + 3_600)
        }
    );
    assert_eq!(error.params(), json!({ "blockedUntil": ts(NOW + 3_600) }));
    assert_eq!(child, Ok(()));
}

#[test]
fn quota_off_refuses_nothing_and_reads_nothing_whatever_the_mode() {
    // Given: quota off in each mode and a user the bucket blocks
    for mode in QuotaMode::ALL {
        let enforcement = QuotaEnforcement::off(mode);
        // When: the decision is asked
        let refused =
            enforcement.refused_places(Some(&user()), blocked_until(NOW + 3_600), ts(NOW));
        // Then: no place is refused, no entry is needed and nothing is cancelled
        assert_eq!(refused, RefusedPlaces::NONE);
        assert!(!enforcement.reads_standing_for(Some(&user())));
        assert!(!enforcement.cancels_work_of(blocked_until(NOW + 3_600), ts(NOW)));
    }
}

#[test]
fn work_for_no_user_is_never_refused() {
    // Given: the strictest mode and a bucket that blocks
    let enforcement = QuotaEnforcement::on(QuotaMode::StopAndCancel);
    // When: a Job runs for no user
    let refused = enforcement.refused_places(None, blocked_until(NOW + 3_600), ts(NOW));
    // Then: nothing is refused and no entry is read
    assert_eq!(refused, RefusedPlaces::NONE);
    assert!(!enforcement.reads_standing_for(None));
    assert_eq!(refused.guard_admits(TreePlace::Top), Ok(()));
}

#[test]
fn an_expired_or_unreadable_entry_refuses_nothing() {
    let enforcement = QuotaEnforcement::on(QuotaMode::StopNewJobs);
    for standing in [
        blocked_until(NOW - 60),
        QuotaStanding::Unreadable,
        QuotaStanding::Unlisted,
    ] {
        let refused = enforcement.refused_places(Some(&user()), standing, ts(NOW));
        assert_eq!(refused, RefusedPlaces::NONE, "{standing:?}");
        assert!(!enforcement.cancels_work_of(standing, ts(NOW)));
    }
}

#[test]
fn the_same_entry_refuses_before_its_instant_and_admits_after_it() {
    let enforcement = QuotaEnforcement::on(QuotaMode::StopNewJobs);
    let standing = blocked_until(NOW + 2);
    let before = enforcement.refused_places(Some(&user()), standing, ts(NOW));
    let after =
        enforcement.refused_places(Some(&user()), standing, ts(NOW) + TimeDelta::seconds(3));
    assert!(before.guard_admits(TreePlace::Top).is_err());
    assert_eq!(after.guard_admits(TreePlace::Top), Ok(()));
}

#[test]
fn only_stop_and_cancel_cancels_the_work_of_a_blocked_user() {
    for (mode, cancels) in [
        (QuotaMode::StopNewTopJobs, false),
        (QuotaMode::StopNewJobs, false),
        (QuotaMode::StopAndCancel, true),
    ] {
        let enforcement = QuotaEnforcement::on(mode);
        assert_eq!(enforcement.cancels_running_work(), cancels, "{mode:?}");
        assert_eq!(
            enforcement.cancels_work_of(blocked_until(NOW + 60), ts(NOW)),
            cancels,
            "{mode:?}"
        );
    }
}

#[test]
fn a_job_with_no_parent_is_a_top_job_and_any_other_a_child() {
    assert_eq!(TreePlace::of(None), TreePlace::Top);
    assert_eq!(TreePlace::of(Some(job_id())), TreePlace::Child);
}

#[test]
fn the_setting_reads_exactly_the_three_published_modes() {
    for mode in QuotaMode::ALL {
        assert_eq!(QuotaMode::from_setting(mode.as_str()), Ok(mode));
    }
    assert_eq!(QuotaMode::DEFAULT, QuotaMode::StopNewTopJobs);
    for other in ["STOP_EVERYTHING", "stop_new_jobs", ""] {
        assert_eq!(
            QuotaMode::from_setting(other),
            Err(JobsError::UnknownEnumValue {
                field: "quota_enforcement",
                value: other.to_owned()
            })
        );
    }
}

#[test]
fn the_stop_cause_maps_its_one_word_both_ways_and_refuses_any_other() {
    assert_eq!(StopCause::QuotaExhausted.as_db_str(), "QUOTA_EXHAUSTED");
    assert_eq!(
        StopCause::from_db_str("QUOTA_EXHAUSTED"),
        Ok(StopCause::QuotaExhausted)
    );
    assert_eq!(StopCause::QuotaExhausted.reason_code(), QUOTA_CANCEL_REASON);
    for other in ["quota_exhausted", "BUDGET", ""] {
        assert!(StopCause::from_db_str(other).is_err(), "{other}");
    }
}
