use crate::domain::keys::ReasonCode;

/// The reason code a quota cancel records on the stop request of a Run, and
/// the reason code of a creation that quota refuses.
pub const QUOTA_CANCEL_REASON: &str = "quota_exhausted";

/// Why a Run is asked to stop, when the runner must know it. Every other stop
/// request carries no cause.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopCause {
    QuotaExhausted,
}

impl StopCause {
    pub fn of_reason(reason_code: &ReasonCode) -> Option<Self> {
        (reason_code.as_str() == QUOTA_CANCEL_REASON).then_some(Self::QuotaExhausted)
    }
}
