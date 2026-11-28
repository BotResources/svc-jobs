use bc_jobs::domain::directory::listing::DirectoryEntry;
use bc_jobs::domain::ids::JobId;
use bc_jobs::ports::directory::TreeDirectory;

use super::Jobs;
use super::quota::gate as quota;
use crate::error::ServiceError;

/// One listed agent of a Tree, and whether it can restart now.
pub struct TreeAgent {
    pub entry: DirectoryEntry,
    pub restartable_now: Option<bool>,
}

/// The listed agents of the Tree of `job_id`. Every agent of a Tree works for
/// the one user of the Tree, so its quota is read once.
pub async fn listed_agents_of_tree(
    jobs: &Jobs,
    job_id: JobId,
) -> Result<Vec<TreeAgent>, ServiceError> {
    let entries = jobs
        .store
        .entries_of_tree(job_id)
        .await?
        .ok_or(ServiceError::JobNotFound)?;
    let quota = quota::refused_places_in_tree_of(jobs, job_id).await?;
    Ok(entries
        .into_iter()
        .filter(|row| row.entry.is_listed())
        .map(|row| TreeAgent {
            restartable_now: row.entry.restartable_now(row.obstacles, quota),
            entry: row.entry,
        })
        .collect())
}
