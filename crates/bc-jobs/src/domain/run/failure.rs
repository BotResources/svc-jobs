use chrono::TimeDelta;
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::keys::ReasonCode;
use crate::domain::storable;
use crate::domain::wire::db_string_serde;
use crate::error::JobsError;

pub const INSTANCE_LOST: &str = "instance_lost";
pub const RUN_TIMEOUT: &str = "run_timeout";
pub const CLAIM_LOST: &str = "claim_lost";
pub const TRIGGER_STRANDED: &str = "trigger_stranded";
pub const PASSPORT_REQUIRED: &str = "passport_required";
pub const TRIGGER_TERMINATED: &str = "trigger_terminated";

/// The longest a runner's retry-after hint postpones the next attempt: 366
/// days. A hint says when a provider will serve again — a rate-limit window, a
/// daily, monthly or yearly quota — and no such period is longer than a year;
/// a later hint is kept at this ceiling. The ceiling never shortens the delay
/// the retry policy computes on its own: the due time is the later of the two.
pub const RETRY_AFTER_CEILING: TimeDelta = TimeDelta::days(366);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum RunFailureKind {
    Transient,
    Permanent,
}

impl RunFailureKind {
    pub fn as_db_str(&self) -> &'static str {
        match self {
            Self::Transient => "TRANSIENT",
            Self::Permanent => "PERMANENT",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self, JobsError> {
        match value {
            "TRANSIENT" => Ok(Self::Transient),
            "PERMANENT" => Ok(Self::Permanent),
            other => Err(JobsError::UnknownEnumValue {
                field: "run_failure_kind",
                value: other.to_owned(),
            }),
        }
    }

    pub fn from_declared(declared: Option<Self>) -> Self {
        declared.unwrap_or(Self::Permanent)
    }

    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Transient)
    }
}

fn guard_object(field: &'static str, value: &Value) -> Result<(), JobsError> {
    if value.is_object() {
        Ok(())
    } else {
        Err(JobsError::NotAJsonObject { field })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunFailureReport {
    kind: RunFailureKind,
    reason_code: ReasonCode,
    params: Value,
    diagnostic: Value,
    retry_after_seconds: Option<i64>,
}

impl RunFailureReport {
    pub fn new(
        kind: RunFailureKind,
        reason_code: ReasonCode,
        params: Value,
        diagnostic: Value,
        retry_after: Option<TimeDelta>,
    ) -> Result<Self, JobsError> {
        guard_object("params", &params)?;
        guard_object("diagnostic", &diagnostic)?;
        let retry_after_seconds = match retry_after {
            None => None,
            Some(hint) if hint >= TimeDelta::zero() => {
                Some(hint.min(RETRY_AFTER_CEILING).num_seconds())
            }
            Some(_) => {
                return Err(JobsError::InvalidDuration {
                    field: "retry_after",
                });
            }
        };
        Ok(Self {
            kind,
            reason_code,
            params: storable::json(params),
            diagnostic: storable::json(diagnostic),
            retry_after_seconds,
        })
    }

    /// A hint declared in whole seconds, as a duration — whatever `i64` the runner
    /// sent, never a panic: past what a duration holds it saturates, and `new`
    /// keeps it at the ceiling, or refuses it when it is negative.
    pub fn declared_retry_after(seconds: i64) -> TimeDelta {
        TimeDelta::try_seconds(seconds).unwrap_or(if seconds < 0 {
            TimeDelta::MIN
        } else {
            TimeDelta::MAX
        })
    }

    pub fn platform(kind: RunFailureKind, reason_code: &str) -> Result<Self, JobsError> {
        Self::new(
            kind,
            ReasonCode::new(reason_code)?,
            Value::Object(serde_json::Map::new()),
            Value::Object(serde_json::Map::new()),
            None,
        )
    }

    pub fn kind(&self) -> RunFailureKind {
        self.kind
    }

    pub fn reason_code(&self) -> &ReasonCode {
        &self.reason_code
    }

    pub fn params(&self) -> &Value {
        &self.params
    }

    pub fn diagnostic(&self) -> &Value {
        &self.diagnostic
    }

    pub fn retry_after(&self) -> Option<TimeDelta> {
        self.retry_after_seconds
            .map(|seconds| TimeDelta::seconds(seconds.clamp(0, RETRY_AFTER_CEILING.num_seconds())))
    }
}

db_string_serde!(RunFailureKind);

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_unspecified_failure_kind_is_permanent() {
        assert_eq!(
            RunFailureKind::from_declared(None),
            RunFailureKind::Permanent
        );
    }

    #[test]
    fn a_declared_failure_kind_is_taken_as_declared() {
        for kind in [RunFailureKind::Transient, RunFailureKind::Permanent] {
            assert_eq!(RunFailureKind::from_declared(Some(kind)), kind);
        }
    }

    #[test]
    fn only_a_transient_failure_is_retryable() {
        assert!(RunFailureKind::Transient.is_retryable());
        assert!(!RunFailureKind::Permanent.is_retryable());
    }

    #[test]
    fn a_report_carries_its_code_params_and_diagnostic_untouched() {
        let report = RunFailureReport::new(
            RunFailureKind::Transient,
            ReasonCode::new("provider_rate_limited").unwrap(),
            json!({ "provider": "acme" }),
            json!({ "http_status": 429 }),
            Some(TimeDelta::seconds(90)),
        )
        .unwrap();
        assert_eq!(report.reason_code().as_str(), "provider_rate_limited");
        assert_eq!(report.params(), &json!({ "provider": "acme" }));
        assert_eq!(report.diagnostic(), &json!({ "http_status": 429 }));
        assert_eq!(report.retry_after(), Some(TimeDelta::seconds(90)));
    }

    #[test]
    fn a_nul_is_dropped_from_every_value_and_marked_in_every_key_of_the_report() {
        // Given: a runner that copied binary output into its report — a NUL in a value, in a
        // nested value, in an array and in a key
        // When: the report is built
        let report = RunFailureReport::new(
            RunFailureKind::Permanent,
            ReasonCode::new("provider_refused").unwrap(),
            json!({ "detail": "core\u{0}dumped" }),
            json!({
                "stderr": ["x\u{0}y", { "deep": "\u{0}z" }],
                "exit\u{0}code": 139,
                "signalled": true,
                "core": null,
            }),
            None,
        )
        .unwrap();
        // Then: no NUL is left — dropped from the values, marked in the key so it stays a key
        // of its own — and nothing else moved
        assert_eq!(report.params(), &json!({ "detail": "coredumped" }));
        assert_eq!(
            report.diagnostic(),
            &json!({
                "stderr": ["xy", { "deep": "z" }],
                "exit\u{FFFD}code": 139,
                "signalled": true,
                "core": null,
            })
        );
    }

    #[test]
    fn a_report_whose_params_are_not_an_object_is_refused() {
        let result = RunFailureReport::new(
            RunFailureKind::Transient,
            ReasonCode::new("provider_rate_limited").unwrap(),
            Value::Null,
            json!({}),
            None,
        );
        assert_eq!(result, Err(JobsError::NotAJsonObject { field: "params" }));
    }

    #[test]
    fn a_report_whose_diagnostic_is_a_bare_value_is_refused() {
        let result = RunFailureReport::new(
            RunFailureKind::Permanent,
            ReasonCode::new("provider_unavailable").unwrap(),
            json!({}),
            json!("boom"),
            None,
        );
        assert_eq!(
            result,
            Err(JobsError::NotAJsonObject {
                field: "diagnostic"
            })
        );
    }

    #[test]
    fn a_retry_hint_past_the_ceiling_is_kept_at_the_ceiling() {
        // Given: hints a year away, past it, and past anything a duration holds
        for (declared, kept) in [
            (TimeDelta::days(366), RETRY_AFTER_CEILING),
            (TimeDelta::days(367), RETRY_AFTER_CEILING),
            (
                RunFailureReport::declared_retry_after(10_000_000_000_000),
                RETRY_AFTER_CEILING,
            ),
            (
                RunFailureReport::declared_retry_after(i64::MAX),
                RETRY_AFTER_CEILING,
            ),
            (TimeDelta::seconds(90), TimeDelta::seconds(90)),
        ] {
            // When: the report is built
            let report = RunFailureReport::new(
                RunFailureKind::Transient,
                ReasonCode::new("provider_quota_exhausted").unwrap(),
                json!({}),
                json!({}),
                Some(declared),
            )
            .unwrap();
            // Then: the failure is kept, its hint bounded by the longest delay Jobs schedules
            assert_eq!(report.retry_after(), Some(kept), "{declared:?}");
        }
    }

    #[test]
    fn a_hint_below_what_a_duration_holds_is_still_negative_and_refused() {
        // Given: the most negative hint a runner can send
        let declared = RunFailureReport::declared_retry_after(i64::MIN);
        // When/Then: saturating never turns it into a positive delay
        assert_eq!(
            RunFailureReport::new(
                RunFailureKind::Transient,
                ReasonCode::new("provider_rate_limited").unwrap(),
                json!({}),
                json!({}),
                Some(declared),
            ),
            Err(JobsError::InvalidDuration {
                field: "retry_after"
            })
        );
    }

    #[test]
    fn a_negative_retry_hint_is_refused() {
        let result = RunFailureReport::new(
            RunFailureKind::Transient,
            ReasonCode::new("provider_rate_limited").unwrap(),
            json!({}),
            json!({}),
            Some(TimeDelta::seconds(-1)),
        );
        assert_eq!(
            result,
            Err(JobsError::InvalidDuration {
                field: "retry_after"
            })
        );
    }
}
