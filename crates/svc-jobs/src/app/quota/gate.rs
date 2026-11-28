use std::sync::Arc;

use bc_jobs::domain::ids::{JobId, KnownUserId, RunId};
use bc_jobs::domain::job::Job;
use bc_jobs::domain::quota::{
    QuotaEnforcement, QuotaMode, QuotaStanding, RefusalsByUser, RefusedPlaces,
};
use bc_jobs::domain::references::KnownUser;
use bc_jobs::ports::quota::QuotaRegister;
use br_core_events::UserId;
use futures::future::try_join_all;

use crate::app::Jobs;
use crate::error::ServiceError;

/// Quota enforcement as the deployment set it, with the blocked users bucket
/// when — and only when — it is on.
#[derive(Clone)]
pub enum QuotaGate {
    Off {
        mode: QuotaMode,
    },
    On {
        mode: QuotaMode,
        register: Arc<dyn QuotaRegister>,
    },
}

impl QuotaGate {
    pub fn enforcement(&self) -> QuotaEnforcement {
        match self {
            Self::Off { mode } => QuotaEnforcement::off(*mode),
            Self::On { mode, .. } => QuotaEnforcement::on(*mode),
        }
    }

    /// The bucket, when quota is on.
    fn register(&self) -> Option<&dyn QuotaRegister> {
        match self {
            Self::Off { .. } => None,
            Self::On { register, .. } => Some(register.as_ref()),
        }
    }

    /// What the bucket holds for `user` now; nothing is read when quota is off.
    pub async fn standing_of(&self, user: KnownUserId) -> Result<QuotaStanding, ServiceError> {
        match self.register() {
            None => Ok(QuotaStanding::Unlisted),
            Some(register) => Ok(register.standing_of(user).await?),
        }
    }
}

/// Where quota refuses a new Job for `runs_for`, now. Quota off, or work for
/// no user, reads nothing.
pub async fn refused_places(
    jobs: &Jobs,
    runs_for: Option<&KnownUser>,
) -> Result<RefusedPlaces, ServiceError> {
    let enforcement = jobs.quota.enforcement();
    let Some(user) = runs_for.filter(|_| enforcement.reads_standing_for(runs_for)) else {
        return Ok(RefusedPlaces::NONE);
    };
    let standing = jobs
        .quota
        .standing_of(KnownUserId::new(user.id().0)?)
        .await?;
    Ok(enforcement.refused_places(runs_for, standing, jobs.clock.now()))
}

/// Where quota refuses a new Job in the Tree of `job_id`: every Job of a Tree
/// runs for the user of its Initial Job. Quota off, nothing is read; a Job
/// Jobs does not know is refused nothing here, its use case refuses it.
pub async fn refused_places_in_tree_of(
    jobs: &Jobs,
    job_id: JobId,
) -> Result<RefusedPlaces, ServiceError> {
    if !jobs.quota.enforcement().is_enabled() {
        return Ok(RefusedPlaces::NONE);
    }
    match jobs.load(job_id).await? {
        Some(job) => refused_places(jobs, job.triggered_by()).await,
        None => Ok(RefusedPlaces::NONE),
    }
}

/// As [`refused_places_in_tree_of`], for the Tree of a Run.
pub async fn refused_places_in_tree_of_run(
    jobs: &Jobs,
    run_id: RunId,
) -> Result<RefusedPlaces, ServiceError> {
    if !jobs.quota.enforcement().is_enabled() {
        return Ok(RefusedPlaces::NONE);
    }
    match jobs.store.job_of_run(run_id.as_uuid()).await? {
        Some(job_id) => refused_places_in_tree_of(jobs, job_id).await,
        None => Ok(RefusedPlaces::NONE),
    }
}

/// Where quota refuses a new Job for each user whose entry the decisions on
/// `shown` read — one read per user, side by side. Quota off, nothing is read.
pub async fn refusals_for<'a>(
    jobs: &Jobs,
    shown: impl IntoIterator<Item = &'a Job>,
) -> Result<RefusalsByUser, ServiceError> {
    let enforcement = jobs.quota.enforcement();
    if !enforcement.is_enabled() {
        return Ok(RefusalsByUser::default());
    }
    let users = RefusalsByUser::users_to_read(shown)?;
    let now = jobs.clock.now();
    let read = try_join_all(users.into_iter().map(|user| async move {
        let runs_for = KnownUser::id_only(UserId(user.as_uuid()))?;
        let standing = jobs.quota.standing_of(user).await?;
        let refused = enforcement.refused_places(Some(&runs_for), standing, now);
        Ok::<_, ServiceError>((user, refused))
    }))
    .await?;
    Ok(RefusalsByUser::of(read))
}
