use crate::error::JobsError;

/// What a block stops, as the deployment chose it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum QuotaMode {
    /// A Job with no parent is refused; a child Job is accepted; the Jobs that
    /// exist go on.
    StopNewTopJobs,
    /// Every new Job is refused, a child Job too; the Jobs that exist go on.
    StopNewJobs,
    /// As `StopNewJobs`, and the non-terminal Jobs of a user are cancelled each
    /// time Jobs sees an entry that blocks them.
    StopAndCancel,
}

impl QuotaMode {
    pub const DEFAULT: Self = Self::StopNewTopJobs;
    pub const ALL: [Self; 3] = [Self::StopNewTopJobs, Self::StopNewJobs, Self::StopAndCancel];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::StopNewTopJobs => "STOP_NEW_TOP_JOBS",
            Self::StopNewJobs => "STOP_NEW_JOBS",
            Self::StopAndCancel => "STOP_AND_CANCEL",
        }
    }

    pub fn from_setting(value: &str) -> Result<Self, JobsError> {
        match value {
            "STOP_NEW_TOP_JOBS" => Ok(Self::StopNewTopJobs),
            "STOP_NEW_JOBS" => Ok(Self::StopNewJobs),
            "STOP_AND_CANCEL" => Ok(Self::StopAndCancel),
            other => Err(JobsError::UnknownEnumValue {
                field: "quota_enforcement",
                value: other.to_owned(),
            }),
        }
    }

    pub(super) fn refuses_children(self) -> bool {
        match self {
            Self::StopNewTopJobs => false,
            Self::StopNewJobs | Self::StopAndCancel => true,
        }
    }
}

/// Whether quota enforcement is on, and its mode. Off, nothing of quota
/// applies, whatever the mode says: the mode is still published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QuotaEnforcement {
    enabled: bool,
    mode: QuotaMode,
}

impl QuotaEnforcement {
    pub fn on(mode: QuotaMode) -> Self {
        Self {
            enabled: true,
            mode,
        }
    }

    pub fn off(mode: QuotaMode) -> Self {
        Self {
            enabled: false,
            mode,
        }
    }

    pub fn is_enabled(self) -> bool {
        self.enabled
    }

    pub fn mode(self) -> QuotaMode {
        self.mode
    }

    /// Whether Jobs watches the bucket to cancel the work of a user that
    /// becomes blocked.
    pub fn cancels_running_work(self) -> bool {
        self.enabled && self.mode == QuotaMode::StopAndCancel
    }
}
