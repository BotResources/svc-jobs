use async_trait::async_trait;

use crate::domain::ids::KnownUserId;
use crate::domain::quota::QuotaStanding;
use crate::ports::PortError;

/// The blocked users bucket the quota service of the deployment writes. Jobs
/// reads one user's entry when it decides on a new Job for them; it never
/// writes the bucket.
#[async_trait]
pub trait QuotaRegister: Send + Sync {
    /// What the bucket holds for the user now. An entry that cannot be read
    /// is `Unreadable`, never an error: it blocks nobody.
    async fn standing_of(&self, user_id: KnownUserId) -> Result<QuotaStanding, PortError>;
}
