//! In `STOP_AND_CANCEL`, every pod watches the blocked users bucket from its
//! first entry: at start, the entries already there; then each write. An entry
//! that blocks its user cancels the user's non-terminal Jobs; a second sight
//! of it finds nothing left to cancel. Deletions say nothing to Jobs.

use std::sync::Arc;

use async_nats::jetstream::kv::Operation;
use contract_jobs::quota::quota_blocked_user;
use futures::StreamExt;

use super::BlockedUsers;
use super::blocked_users::standing_of_entry;
use crate::app::{Jobs, quota};
use crate::error::ServiceError;
use crate::supervision::Established;

const EVERY_KEY: &str = ">";

pub async fn watch(
    blocked: BlockedUsers,
    jobs: Arc<Jobs>,
    established: Established,
) -> Result<(), ServiceError> {
    let entries = blocked
        .store()
        .watch_with_history(EVERY_KEY)
        .await
        .map_err(|error| ServiceError::Infra(error.to_string()))?;
    established.signal();
    let mut entries = std::pin::pin!(entries);
    while let Some(entry) = entries.next().await {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                tracing::warn!(error = %error, "the blocked users watch yielded an error");
                continue;
            }
        };
        if entry.operation != Operation::Put {
            continue;
        }
        let Some(user_id) = quota_blocked_user(&entry.key) else {
            tracing::warn!(
                key = %entry.key,
                "a blocked users key that names no user blocks nobody"
            );
            continue;
        };
        let standing = standing_of_entry(&entry.key, &entry.value);
        if let Err(error) = quota::cancel_work_of(&jobs, user_id, standing).await {
            tracing::warn!(
                key = %entry.key,
                error = %error,
                "cancelling the work of a blocked user failed; the next sight of the entry retries"
            );
        }
    }
    Ok(())
}
