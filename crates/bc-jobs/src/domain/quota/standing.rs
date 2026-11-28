use chrono::{DateTime, Utc};

/// What the blocked users bucket holds for one user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaStanding {
    /// No entry: the user is not blocked.
    Unlisted,
    /// An entry that blocks the user while `blocked_until` is later than now.
    Listed { blocked_until: DateTime<Utc> },
    /// An entry that cannot be read. It blocks nobody.
    Unreadable,
}

impl QuotaStanding {
    /// The instant the user stays blocked until, when they are blocked at `now`.
    pub fn blocked_at(self, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
        match self {
            Self::Listed { blocked_until } if blocked_until > now => Some(blocked_until),
            Self::Listed { .. } | Self::Unlisted | Self::Unreadable => None,
        }
    }
}
