use crate::domain::access::PrincipalFacts;
use crate::domain::actions::{Affordance, Availability};
use crate::domain::job::Job;
use crate::domain::job::parenting::{ParentContext, guard_admits_work};
use crate::domain::job::status::JobStatus;
use crate::domain::quota::{RefusedPlaces, TreePlace};
use crate::error::JobsError;

pub const CANCEL: &str = "cancel";
pub const MANUAL_RETRY: &str = "manual_retry";
pub const DELETE: &str = "delete";
pub const FORCE_PRIORITY: &str = "force_priority";

impl Job {
    pub fn guard_cancel(&self) -> Result<(), JobsError> {
        self.guard_not_deleted()?;
        self.guard_not_terminal()
    }

    /// The one manual-retry decision, shared by the command and its
    /// affordance. `quota` is where quota refuses a new Job for the user the
    /// Job runs for, now; it is weighed last, so every other reason shows
    /// first.
    pub fn guard_manual_retry(
        &self,
        parent: ParentContext<'_>,
        quota: RefusedPlaces,
    ) -> Result<(), JobsError> {
        self.guard_manual_retry_under(parent.resolve(self.parent_job_id())?, quota)
    }

    fn guard_manual_retry_under(
        &self,
        parent: Option<&Job>,
        quota: RefusedPlaces,
    ) -> Result<(), JobsError> {
        self.guard_not_deleted()?;
        if self.status() != JobStatus::Failed {
            return Err(JobsError::JobNotFailed {
                status: self.status().as_db_str(),
            });
        }
        if self.tree_scrubbed() {
            return Err(JobsError::TreeScrubbed);
        }
        if let Some(record) = self.manual_retry() {
            return Err(JobsError::ManualRetryAlreadyStarted {
                successor_job_id: record.successor_job_id().as_uuid(),
            });
        }
        if let Some(parent) = parent {
            guard_admits_work(parent)?;
        }
        quota.guard_admits(TreePlace::of(self.parent_job_id()))
    }

    pub fn guard_delete(&self) -> Result<(), JobsError> {
        if self.is_deleted() {
            return Err(JobsError::JobAlreadyDeleted);
        }
        self.guard_terminal()?;
        match self.manual_retry() {
            Some(record) => record.guard_successor_settled(),
            None => Ok(()),
        }
    }

    pub fn guard_force_priority(&self, principal: &PrincipalFacts) -> Result<(), JobsError> {
        principal.guard_super_user()?;
        self.guard_not_deleted()?;
        self.guard_not_terminal()
    }

    pub fn can_force_priority(&self, principal: &PrincipalFacts) -> Availability {
        Availability::from_guard(self.guard_force_priority(principal))
    }

    /// Who may cancel comes first: an administrator any Job, another active
    /// human a Job that runs for them; then the Job's own state.
    pub fn guard_cancel_by(&self, principal: &PrincipalFacts) -> Result<(), JobsError> {
        principal.guard_cancels_job(self.triggered_by())?;
        self.guard_cancel()
    }

    pub fn can_cancel(&self, principal: &PrincipalFacts) -> Availability {
        Availability::from_guard(self.guard_cancel_by(principal))
    }

    pub fn can_manual_retry(
        &self,
        parent: ParentContext<'_>,
        quota: RefusedPlaces,
    ) -> Result<Availability, JobsError> {
        let parent = parent.resolve(self.parent_job_id())?;
        Ok(Availability::from_guard(
            self.guard_manual_retry_under(parent, quota),
        ))
    }

    pub fn can_delete(&self) -> Availability {
        Availability::from_guard(self.guard_delete())
    }

    /// `quota` is where quota refuses a new Job for the user this Job runs
    /// for, now; only `manual_retry` reads it.
    pub fn affordances(
        &self,
        parent: ParentContext<'_>,
        quota: RefusedPlaces,
        principal: &PrincipalFacts,
    ) -> Result<Vec<Affordance>, JobsError> {
        Ok(vec![
            Affordance::new(CANCEL, self.can_cancel(principal)),
            Affordance::new(
                MANUAL_RETRY,
                administrators_only(principal, self.can_manual_retry(parent, quota)?),
            ),
            Affordance::new(DELETE, administrators_only(principal, self.can_delete())),
            Affordance::new(FORCE_PRIORITY, self.can_force_priority(principal)),
        ])
    }
}

/// Manual retry and deletion stay with platform administrators: anyone else
/// sees them blocked by who they are before what the Job is.
fn administrators_only(principal: &PrincipalFacts, on_the_job: Availability) -> Availability {
    match principal.guard_platform_administrator() {
        Ok(()) => on_the_job,
        Err(refusal) => Availability::from_guard(Err(refusal)),
    }
}

#[cfg(test)]
mod tests;
