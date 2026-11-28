//! Whenever quota is on, every pod watches the blocked users bucket from its
//! first entry: at start, the entries already there; then each write and
//! each deletion.
//!
//! - In `STOP_AND_CANCEL`, an entry that blocks its user cancels the user's
//!   non-terminal Jobs; a second sight of it finds nothing left to cancel.
//! - In every mode, a write or a deletion seen live, and the instant an entry
//!   names when it passes, change what the user's FAILED Jobs afford: the
//!   views that show them are told. The entries replayed at start are not
//!   announced — the views opened since then were built with them — but the
//!   instants they name are awaited again.
//!
//! A failure that another attempt may not meet ends the attempt: the
//! supervisor starts the watch again after its backoff, and the replay runs
//! every (idempotent) sweep again. An entry Jobs cannot read blocks nobody.

use std::sync::Arc;
use std::time::Duration;

use async_nats::jetstream::kv::Operation;
use bc_jobs::domain::ids::KnownUserId;
use bc_jobs::domain::quota::QuotaStanding;
use chrono::{DateTime, Utc};
use contract_jobs::quota::quota_blocked_user;
use futures::StreamExt;
use tokio::task::JoinSet;

use super::BlockedUsers;
use super::blocked_users::standing_of_entry;
use crate::app::Jobs;
use crate::app::quota::{affordances, cancel_blocked};
use crate::error::ServiceError;
use crate::supervision::Established;

const EVERY_KEY: &str = ">";

/// A little past the instant an entry names, so that the decision taken then
/// already finds the user unblocked.
const PAST_THE_INSTANT: Duration = Duration::from_secs(1);

pub async fn watch(
    blocked: BlockedUsers,
    jobs: Arc<Jobs>,
    established: Established,
) -> Result<(), ServiceError> {
    let store = blocked.store();
    let replayed_up_to = store
        .status()
        .await
        .map_err(|error| ServiceError::Infra(format!("the blocked users bucket: {error}")))?
        .info
        .state
        .last_sequence;
    let entries = store
        .watch_with_history(EVERY_KEY)
        .await
        .map_err(|error| ServiceError::Infra(error.to_string()))?;
    established.signal();
    // Dropped with the attempt: a new attempt awaits the instants again.
    let mut instants = JoinSet::new();
    let mut entries = std::pin::pin!(entries);
    while let Some(entry) = entries.next().await {
        let entry = entry.map_err(|error| {
            ServiceError::Infra(format!("the blocked users watch failed: {error}"))
        })?;
        while instants.try_join_next().is_some() {}
        let Some(user) = quota_blocked_user(&entry.key).and_then(|id| KnownUserId::new(id).ok())
        else {
            tracing::warn!(
                key = %entry.key,
                "a blocked users key that names no user blocks nobody"
            );
            continue;
        };
        let standing = match entry.operation {
            Operation::Put => standing_of_entry(&entry.key, &entry.value),
            Operation::Delete | Operation::Purge => QuotaStanding::Unlisted,
        };
        cancel_blocked::cancel_work_of(&jobs, user, standing).await?;
        if entry.revision > replayed_up_to {
            announce(&jobs, user).await?;
        }
        if let Some(until) = standing.blocked_at(jobs.clock.now()) {
            instants.spawn(announce_at(Arc::clone(&jobs), user, until));
        }
    }
    Ok(())
}

/// Tells the views of `user`'s FAILED Jobs that their affordances changed.
/// Only a failure another attempt may not meet ends the watch.
async fn announce(jobs: &Jobs, user: KnownUserId) -> Result<(), ServiceError> {
    match affordances::announce(jobs, user).await {
        Err(error) if !error.is_transient() => {
            tracing::warn!(
                user_id = %user.as_uuid(),
                error = %error,
                "the affordance changes of a blocked user could not be announced"
            );
            Ok(())
        }
        outcome => outcome,
    }
}

/// Once `until` has passed, the user is no longer blocked: their FAILED Jobs
/// may be retried again, and their views are told.
async fn announce_at(jobs: Arc<Jobs>, user: KnownUserId, until: DateTime<Utc>) {
    let wait = (until - jobs.clock.now()).to_std().unwrap_or_default() + PAST_THE_INSTANT;
    tokio::time::sleep(wait).await;
    if let Err(error) = affordances::announce(&jobs, user).await {
        tracing::warn!(
            user_id = %user.as_uuid(),
            error = %error,
            "the end of a block could not be announced to the views of the user"
        );
    }
}
