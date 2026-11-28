use chrono::{DateTime, Utc};

use super::{QuotaEnforcement, QuotaStanding};
use crate::domain::ids::JobId;
use crate::domain::references::KnownUser;
use crate::error::JobsError;

/// Where a new Job stands in its Tree, for quota: a Job with no parent (one
/// that is its own parent) or a child Job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreePlace {
    Top,
    Child,
}

impl TreePlace {
    pub fn of(parent_job_id: Option<JobId>) -> Self {
        match parent_job_id {
            None => Self::Top,
            Some(_) => Self::Child,
        }
    }
}

/// The places of a Tree where quota refuses a new Job for one user, now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefusedPlaces {
    blocked_until: Option<DateTime<Utc>>,
    top: bool,
    child: bool,
}

impl RefusedPlaces {
    pub const NONE: Self = Self {
        blocked_until: None,
        top: false,
        child: false,
    };

    pub fn refuses(self, place: TreePlace) -> bool {
        match place {
            TreePlace::Top => self.top,
            TreePlace::Child => self.child,
        }
    }

    pub fn guard_admits(self, place: TreePlace) -> Result<(), JobsError> {
        match self.blocked_until {
            Some(blocked_until) if self.refuses(place) => {
                Err(JobsError::QuotaExhausted { blocked_until })
            }
            _ => Ok(()),
        }
    }
}

impl QuotaEnforcement {
    /// Whether the decision needs the user's entry at all.
    pub fn reads_standing_for(self, runs_for: Option<&KnownUser>) -> bool {
        self.is_enabled() && runs_for.is_some()
    }

    /// The one quota decision: where a new Job for `runs_for` is refused, given
    /// what the bucket holds for them. Work for no user is never refused.
    pub fn refused_places(
        self,
        runs_for: Option<&KnownUser>,
        standing: QuotaStanding,
        now: DateTime<Utc>,
    ) -> RefusedPlaces {
        if !self.reads_standing_for(runs_for) {
            return RefusedPlaces::NONE;
        }
        match standing.blocked_at(now) {
            None => RefusedPlaces::NONE,
            Some(blocked_until) => RefusedPlaces {
                blocked_until: Some(blocked_until),
                top: true,
                child: self.mode().refuses_children(),
            },
        }
    }

    /// Whether an entry seen for a user makes Jobs cancel their running work.
    pub fn cancels_work_of(self, standing: QuotaStanding, now: DateTime<Utc>) -> bool {
        self.cancels_running_work() && standing.blocked_at(now).is_some()
    }
}
