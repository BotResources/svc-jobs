use bc_jobs::domain::ids::KnownUserId;
use bc_jobs::ports::PortError;
use uuid::Uuid;

use super::PgStore;
use super::hydrate::unavailable;

impl PgStore {
    /// The Jobs of a user that no resolution ended, oldest first, so that an
    /// ancestor comes before the Jobs below it.
    pub async fn live_jobs_of_user(&self, user: KnownUserId) -> Result<Vec<Uuid>, PortError> {
        sqlx::query_scalar(
            "SELECT j.id::uuid FROM jobs j \
             WHERE j.triggered_by_id = $1 \
               AND NOT EXISTS (SELECT 1 FROM job_resolutions jr WHERE jr.job_id = j.id) \
             ORDER BY j.created_at, j.id",
        )
        .bind(user.as_uuid())
        .fetch_all(self.pool())
        .await
        .map_err(unavailable)
    }

    /// The Jobs of a user that a failure ended, deleted or not: the ones whose
    /// manual retry quota may open or close. The domain judges each of them.
    pub async fn failed_jobs_of_user(&self, user: KnownUserId) -> Result<Vec<Uuid>, PortError> {
        sqlx::query_scalar(
            "SELECT j.id::uuid FROM jobs j \
             WHERE j.triggered_by_id = $1 \
               AND EXISTS (SELECT 1 FROM job_resolutions jr \
                           WHERE jr.job_id = j.id AND jr.kind = 'FAILED') \
             ORDER BY j.created_at, j.id",
        )
        .bind(user.as_uuid())
        .fetch_all(self.pool())
        .await
        .map_err(unavailable)
    }
}
