use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The payload schema version of the blocked user entry and of the quota
/// enforcement entry. Their own constant: it moves only with their formats.
pub const QUOTA_WIRE_VERSION: u8 = 1;

pub const QUOTA_BLOCKED_BUCKET: &str = "JOBS_QUOTA_BLOCKED";
pub const QUOTA_ENFORCEMENT_KEY: &str = "jobs.quota_enforcement";

pub const QUOTA_MODE_STOP_NEW_TOP_JOBS: &str = "STOP_NEW_TOP_JOBS";
pub const QUOTA_MODE_STOP_NEW_JOBS: &str = "STOP_NEW_JOBS";
pub const QUOTA_MODE_STOP_AND_CANCEL: &str = "STOP_AND_CANCEL";

fn wire_version() -> u8 {
    QUOTA_WIRE_VERSION
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaBlock {
    #[serde(default = "wire_version")]
    pub version: u8,
    pub blocked_until: DateTime<Utc>,
}

pub fn quota_blocked_key(user_id: Uuid) -> String {
    user_id.as_hyphenated().to_string()
}

pub fn quota_blocked_user(key: &str) -> Option<Uuid> {
    let user_id = Uuid::try_parse(key).ok()?;
    (quota_blocked_key(user_id) == key).then_some(user_id)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QuotaEnforcementMode {
    StopNewTopJobs,
    StopNewJobs,
    StopAndCancel,
}

impl QuotaEnforcementMode {
    pub const ALL: [Self; 3] = [Self::StopNewTopJobs, Self::StopNewJobs, Self::StopAndCancel];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::StopNewTopJobs => QUOTA_MODE_STOP_NEW_TOP_JOBS,
            Self::StopNewJobs => QUOTA_MODE_STOP_NEW_JOBS,
            Self::StopAndCancel => QUOTA_MODE_STOP_AND_CANCEL,
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        match code {
            QUOTA_MODE_STOP_NEW_TOP_JOBS => Some(Self::StopNewTopJobs),
            QUOTA_MODE_STOP_NEW_JOBS => Some(Self::StopNewJobs),
            QUOTA_MODE_STOP_AND_CANCEL => Some(Self::StopAndCancel),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuotaEnforcement {
    #[serde(default = "wire_version")]
    pub version: u8,
    pub enabled: bool,
    pub mode: QuotaEnforcementMode,
}

#[cfg(test)]
mod tests;
