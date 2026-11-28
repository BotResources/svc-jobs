use bc_jobs::domain::quota::{QuotaEnforcement, QuotaMode};

use super::*;

fn refused(result: Result<QuotaEnforcement, ServiceError>) -> (&'static str, String) {
    match result {
        Err(ServiceError::Configuration { key, value }) => (key, value),
        other => panic!("expected a refused configuration, got {other:?}"),
    }
}

#[test]
fn nothing_declared_leaves_quota_off_in_the_default_mode() {
    assert_eq!(
        quota_from(None, None).unwrap(),
        QuotaEnforcement::off(QuotaMode::StopNewTopJobs)
    );
    assert_eq!(
        quota_from(Some(""), Some("")).unwrap(),
        QuotaEnforcement::off(QuotaMode::StopNewTopJobs)
    );
}

#[test]
fn quota_on_reads_each_of_the_three_modes() {
    for mode in QuotaMode::ALL {
        assert_eq!(
            quota_from(Some("true"), Some(mode.as_str())).unwrap(),
            QuotaEnforcement::on(mode)
        );
    }
    assert_eq!(
        quota_from(Some("true"), None).unwrap(),
        QuotaEnforcement::on(QuotaMode::StopNewTopJobs)
    );
}

#[test]
fn quota_off_keeps_the_mode_it_is_given() {
    assert_eq!(
        quota_from(Some("false"), Some("STOP_AND_CANCEL")).unwrap(),
        QuotaEnforcement::off(QuotaMode::StopAndCancel)
    );
}

#[test]
fn an_unknown_mode_is_refused_by_name_whether_quota_is_on_or_off() {
    for enabled in [Some("true"), Some("false"), None] {
        assert_eq!(
            refused(quota_from(enabled, Some("STOP_EVERYTHING"))),
            ("JOBS_QUOTA_ENFORCEMENT", "STOP_EVERYTHING".to_owned())
        );
    }
}

#[test]
fn an_enabled_flag_that_is_not_a_boolean_is_refused_by_name() {
    assert_eq!(
        refused(quota_from(Some("yes"), None)),
        ("JOBS_QUOTA_ENABLED", "yes".to_owned())
    );
}
