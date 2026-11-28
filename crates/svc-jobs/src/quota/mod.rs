//! The quota adapters: the blocked users bucket the quota service of the
//! deployment writes (`JOBS_QUOTA_BLOCKED`), read at the creation of a Job and
//! watched to cancel the work of a user that becomes blocked, and the
//! `jobs.quota_enforcement` entry Jobs publishes at start.
//!
//! Quota off, nothing here is bound: the bucket may be absent, and Jobs never
//! reads it.

pub mod blocked_users;
pub mod offer;
pub mod watch;

use async_nats::jetstream::Context;
use async_nats::jetstream::kv::Store;
use bc_jobs::domain::quota::QuotaEnforcement;
use contract_jobs::quota::QUOTA_BLOCKED_BUCKET;

use crate::error::ServiceError;
pub use blocked_users::BlockedUsers;

/// The bucket, bound only when quota is on; absent then, Jobs does not start.
pub async fn bind(
    jetstream: &Context,
    enforcement: QuotaEnforcement,
) -> Result<Option<BlockedUsers>, ServiceError> {
    if !enforcement.is_enabled() {
        return Ok(None);
    }
    let store: Store = jetstream
        .get_key_value(QUOTA_BLOCKED_BUCKET)
        .await
        .map_err(|error| {
            ServiceError::Infra(format!(
                "quota is on and the declared bucket '{QUOTA_BLOCKED_BUCKET}' is absent: {error}"
            ))
        })?;
    Ok(Some(BlockedUsers::new(store)))
}
