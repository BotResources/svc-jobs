use std::collections::{BTreeSet, HashMap};

use uuid::Uuid;

use super::RefusedPlaces;
use crate::domain::ids::KnownUserId;
use crate::domain::job::Job;
use crate::domain::job::status::JobStatus;
use crate::error::JobsError;

/// Where quota refuses a new Job, per user, as one view read it. A user it
/// does not name is refused nothing: their entry was not needed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RefusalsByUser(HashMap<Uuid, RefusedPlaces>);

impl RefusalsByUser {
    /// The users whose entry the decisions on `shown` read: of all the
    /// gestures on a Job, only the manual retry of a FAILED Job weighs quota.
    pub fn users_to_read<'a>(
        shown: impl IntoIterator<Item = &'a Job>,
    ) -> Result<Vec<KnownUserId>, JobsError> {
        let users: BTreeSet<Uuid> = shown
            .into_iter()
            .filter(|job| job.status() == JobStatus::Failed)
            .filter_map(|job| job.triggered_by().map(|user| user.id().0))
            .collect();
        users.into_iter().map(KnownUserId::new).collect()
    }

    pub fn of(read: impl IntoIterator<Item = (KnownUserId, RefusedPlaces)>) -> Self {
        Self(
            read.into_iter()
                .map(|(user, refused)| (user.as_uuid(), refused))
                .collect(),
        )
    }

    /// Where quota refuses a new Job for the user `job` runs for.
    pub fn for_job(&self, job: &Job) -> RefusedPlaces {
        job.triggered_by()
            .and_then(|user| self.0.get(&user.id().0).copied())
            .unwrap_or(RefusedPlaces::NONE)
    }
}
