//! Quota enforcement in the use cases: the user's entry is read through the
//! `QuotaRegister` port and judged by the one domain decision,
//! `QuotaEnforcement::refused_places`, wherever a new Job is born — a
//! creation, a restart, a manual retry, the restart a mail would wake — and
//! when an entry that blocks a user is seen in `STOP_AND_CANCEL`.

use std::sync::Arc;

use bc_jobs::domain::ids::{JobId, KnownUserId, ResolutionId};
use bc_jobs::domain::ownership::CancelRequester;
use bc_jobs::domain::quota::{QuotaEnforcement, QuotaStanding, RefusedPlaces, TreePlace};
use bc_jobs::domain::references::KnownUser;
use bc_jobs::ports::quota::QuotaRegister;
use uuid::Uuid;

use super::{Jobs, resolve, service_metadata};
use crate::error::ServiceError;

#[derive(Clone)]
pub struct QuotaGate {
    pub enforcement: QuotaEnforcement,
    /// The blocked users bucket, bound only when quota is on.
    pub register: Option<Arc<dyn QuotaRegister>>,
}

/// Where quota refuses a new Job for `runs_for`, now.
pub async fn refused_places(
    jobs: &Jobs,
    runs_for: Option<&KnownUser>,
) -> Result<RefusedPlaces, ServiceError> {
    let enforcement = jobs.quota.enforcement;
    let Some(user) = runs_for.filter(|_| enforcement.reads_standing_for(runs_for)) else {
        return Ok(RefusedPlaces::NONE);
    };
    let register = jobs.quota.register.as_ref().ok_or_else(|| {
        ServiceError::Infra("quota is on and the blocked users bucket is not bound".to_owned())
    })?;
    let standing = register.standing_of(KnownUserId::new(user.id().0)?).await?;
    Ok(enforcement.refused_places(runs_for, standing, jobs.clock.now()))
}

/// Refuses a new Job for `runs_for` at `place` with `quota_exhausted` when
/// quota says so.
pub async fn guard_admits(
    jobs: &Jobs,
    runs_for: Option<&KnownUser>,
    place: TreePlace,
) -> Result<(), ServiceError> {
    Ok(refused_places(jobs, runs_for).await?.guard_admits(place)?)
}

/// Cancels, as an administrator's cancel does, every non-terminal Job of a
/// user whose entry blocks them, when the mode says so. Ancestors go first, so
/// a Job below one already cancelled is reached by its cascade, and finds
/// nothing left when its own turn comes.
pub async fn cancel_work_of(
    jobs: &Jobs,
    user_id: Uuid,
    standing: QuotaStanding,
) -> Result<(), ServiceError> {
    if !jobs
        .quota
        .enforcement
        .cancels_work_of(standing, jobs.clock.now())
    {
        return Ok(());
    }
    let user = KnownUserId::new(user_id)?;
    let metadata = service_metadata();
    for job_id in jobs.store.live_jobs_of_user(user).await? {
        let outcome = resolve::cancel(
            jobs,
            JobId::new(job_id)?,
            ResolutionId::new(jobs.ids.next())?,
            CancelRequester::Quota,
            &metadata,
        )
        .await;
        if let Err(error) = outcome {
            tracing::warn!(
                job_id = %job_id,
                error = %error,
                "a quota cancel could not be applied; the next sight of the entry retries"
            );
        }
    }
    Ok(())
}
