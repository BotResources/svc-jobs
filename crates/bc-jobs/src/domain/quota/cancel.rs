use serde::{Deserialize, Serialize};

use crate::domain::wire::db_string_serde;
use crate::error::JobsError;

/// The reason code a quota cancel records on the stop request of a Run, and
/// the reason code of a creation that quota refuses.
pub const QUOTA_CANCEL_REASON: &str = "quota_exhausted";

/// Why a Run is asked to stop, when the runner must know it. It travels on
/// the stop request itself; every other stop request carries no cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub enum StopCause {
    QuotaExhausted,
}

impl StopCause {
    pub fn as_db_str(&self) -> &'static str {
        match self {
            Self::QuotaExhausted => "QUOTA_EXHAUSTED",
        }
    }

    pub fn from_db_str(value: &str) -> Result<Self, JobsError> {
        match value {
            "QUOTA_EXHAUSTED" => Ok(Self::QuotaExhausted),
            other => Err(JobsError::UnknownEnumValue {
                field: "stop_cause",
                value: other.to_owned(),
            }),
        }
    }

    /// The reason code the stop request records for this cause.
    pub fn reason_code(self) -> &'static str {
        match self {
            Self::QuotaExhausted => QUOTA_CANCEL_REASON,
        }
    }
}

db_string_serde!(StopCause);
