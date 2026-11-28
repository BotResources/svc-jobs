//! `STOP_AND_CANCEL`: the non-terminal Jobs of a user whose entry blocks them
//! are cancelled, as an administrator's cancel does, each time Jobs sees that
//! entry — and a Job queued for that user after the sweep listed their Jobs is
//! cancelled once its creation has committed.

use std::collections::BTreeMap;

use bc_jobs::JobsError;
use bc_jobs::domain::ids::{JobId, KnownUserId, ResolutionId};
use bc_jobs::domain::ownership::CancelRequester;
use bc_jobs::domain::quota::QuotaStanding;
use bc_jobs::event::job::JobEvent;

use crate::app::{Jobs, resolve, service_metadata};
use crate::error::ServiceError;

/// Cancels every non-terminal Job of `user` when `standing` blocks them and
/// the mode says so. Ancestors go first, so a Job below one already cancelled
/// is reached by its cascade and is found ended when its own turn comes.
///
/// A failure that a later attempt may not meet (the bus, the database, a lost
/// race) is returned, so the watch starts again and its replay sweeps again:
/// every sweep is idempotent. Any other refusal is logged and the sweep goes on.
pub async fn cancel_work_of(
    jobs: &Jobs,
    user: KnownUserId,
    standing: QuotaStanding,
) -> Result<(), ServiceError> {
    if !jobs
        .quota
        .enforcement()
        .cancels_work_of(standing, jobs.clock.now())
    {
        return Ok(());
    }
    for job_id in jobs.store.live_jobs_of_user(user).await? {
        cancel_one(jobs, JobId::new(job_id)?).await?;
    }
    Ok(())
}

/// The post-commit step of a creation in `STOP_AND_CANCEL`: a Job queued for
/// a user who is blocked now — its creation read the entry just before the
/// quota service wrote it, and the sweep listed the user's Jobs before the
/// creation committed — is cancelled here, so no new work of a blocked user
/// escapes. Quota off, or in another mode, nothing is read.
pub async fn cancel_new_work(jobs: &Jobs, committed: &[(JobId, Vec<JobEvent>)]) {
    if !jobs.quota.enforcement().cancels_running_work() {
        return;
    }
    let mut queued: BTreeMap<uuid::Uuid, Vec<JobId>> = BTreeMap::new();
    for (job_id, events) in committed {
        for event in events {
            if let JobEvent::JobQueued(fact) = event
                && let Some(user) = &fact.triggered_by
            {
                queued.entry(user.id().0).or_default().push(*job_id);
            }
        }
    }
    for (user, job_ids) in queued {
        if let Err(error) = cancel_queued(jobs, user, &job_ids).await {
            tracing::warn!(
                user_id = %user,
                error = %error,
                "the Jobs just queued for a user could not be checked against quota; \
                 the next sight of their entry sweeps them"
            );
        }
    }
}

async fn cancel_queued(
    jobs: &Jobs,
    user: uuid::Uuid,
    job_ids: &[JobId],
) -> Result<(), ServiceError> {
    let standing = jobs.quota.standing_of(KnownUserId::new(user)?).await?;
    if !jobs
        .quota
        .enforcement()
        .cancels_work_of(standing, jobs.clock.now())
    {
        return Ok(());
    }
    for job_id in job_ids {
        Box::pin(cancel_one(jobs, *job_id)).await?;
    }
    Ok(())
}

async fn cancel_one(jobs: &Jobs, job_id: JobId) -> Result<(), ServiceError> {
    let outcome = resolve::cancel(
        jobs,
        job_id,
        ResolutionId::new(jobs.ids.next())?,
        CancelRequester::Quota,
        &service_metadata(),
    )
    .await;
    match outcome {
        Ok(()) => Ok(()),
        Err(ServiceError::Domain(JobsError::JobAlreadyTerminal { .. })) => {
            tracing::debug!(
                job_id = %job_id.as_uuid(),
                "a quota cancel found its Job already ended"
            );
            Ok(())
        }
        Err(error) if error.is_transient() => Err(error),
        Err(error) => {
            tracing::warn!(
                job_id = %job_id.as_uuid(),
                code = error.to_string(),
                "a quota cancel was refused; the sweep goes on"
            );
            Ok(())
        }
    }
}
