//! A block, its deletion and its end change what the FAILED Jobs of the user
//! afford: the manual retry opens or closes. Jobs tells it to the views that
//! show those Jobs with one `JobAffordancesChanged` per Job, and the views
//! re-project them through the same decision as the command.

use std::collections::HashMap;

use bc_jobs::domain::ids::{JobId, KnownUserId};
use bc_jobs::domain::job::Job;
use bc_jobs::policies::affordances::quota_affordances_changed;
use uuid::Uuid;

use crate::app::write::JobChange;
use crate::app::{Jobs, service_metadata};
use crate::error::ServiceError;

/// How many affordance changes one transaction carries.
const BATCH: usize = 100;

/// Tells the views of `user`'s retryable FAILED Jobs that their affordances
/// changed. Quota off, nothing happens.
pub async fn announce(jobs: &Jobs, user: KnownUserId) -> Result<(), ServiceError> {
    if !jobs.quota.enforcement().is_enabled() {
        return Ok(());
    }
    let ids = jobs.store.failed_jobs_of_user(user).await?;
    if ids.is_empty() {
        return Ok(());
    }
    let failed = jobs.store.load_batch(&ids).await?;
    let parent_ids: Vec<Uuid> = failed
        .iter()
        .filter_map(|job| job.parent_job_id().map(|id| id.as_uuid()))
        .collect();
    let parents = if parent_ids.is_empty() {
        Vec::new()
    } else {
        jobs.store.load_batch(&parent_ids).await?
    };
    let by_id: HashMap<JobId, &Job> = parents.iter().map(|parent| (parent.id(), parent)).collect();
    let events = quota_affordances_changed(&failed, |job| {
        job.parent_job_id()
            .and_then(|parent| by_id.get(&parent).copied())
    });
    let mut changes: Vec<JobChange> = events
        .into_iter()
        .map(|event| JobChange::new(event.job_id(), None, vec![event]))
        .collect();
    let metadata = service_metadata();
    while !changes.is_empty() {
        let rest = changes.split_off(changes.len().min(BATCH));
        jobs.commit(changes, &metadata).await?;
        changes = rest;
    }
    Ok(())
}
