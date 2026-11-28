use std::collections::HashMap;
use std::sync::Arc;

use async_graphql::Result;
use bc_jobs::domain::access::PrincipalFacts;
use bc_jobs::domain::actions::Affordance as DomainAffordance;
use bc_jobs::domain::job::Job;
use bc_jobs::domain::job::parenting::ParentContext;
use bc_jobs::domain::keys::RunnerTypeKey;
use bc_jobs::domain::quota::{RefusalsByUser, RefusedPlaces};
use bc_jobs::ports::job::JobReader;
use br_util_graphql::Affordance;
use uuid::Uuid;

use super::error::edge_error;
use super::state::EdgeState;
use super::tree::JobTree;
use super::types::fleet::{GqlRunnerTypeView, view_of};
use super::types::job::{GqlJobSummaryView, GqlJobView};
use super::types::my_job::GqlMyJobView;
use crate::db::PgStore;

const UNSTATED_BLOCK: &str = "unstated";

pub fn affordance_list(domain: Vec<DomainAffordance>) -> Vec<Affordance> {
    domain.iter().map(affordance).collect()
}

fn affordance(source: &DomainAffordance) -> Affordance {
    match (source.allowed(), source.reason_code()) {
        (true, _) => Affordance::allow(source.action()),
        (false, None) => Affordance::block(source.action(), UNSTATED_BLOCK),
        (false, Some(reason_code)) => {
            let blocked = Affordance::block(source.action(), reason_code);
            match source.params().and_then(|params| params.as_object()) {
                None => blocked,
                Some(fields) => blocked.with_params(
                    fields
                        .iter()
                        .map(|(key, value)| (key.clone(), rendered(value))),
                ),
            }
        }
    }
}

fn rendered(value: &serde_json::Value) -> String {
    match value {
        serde_json::Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// The affordances of `job` for `principal`: the domain decides, `quota`
/// being where quota refuses a new Job for the user `job` runs for.
pub fn affordances_of(
    job: &Job,
    parent: Option<&Job>,
    quota: RefusedPlaces,
    principal: &PrincipalFacts,
) -> Result<Vec<Affordance>> {
    let context = match (job.parent_job_id(), parent) {
        (Some(_), Some(parent)) => ParentContext::Loaded(parent),
        _ => ParentContext::Root,
    };
    let computed = job
        .affordances(context, quota, principal)
        .map_err(edge_error)?;
    Ok(affordance_list(computed))
}

/// The quota each decision on `shown` reads, one read per user.
pub async fn refusals_of<'a>(
    state: &EdgeState,
    shown: impl IntoIterator<Item = &'a Job>,
) -> Result<RefusalsByUser> {
    crate::app::quota::gate::refusals_for(&state.jobs, shown)
        .await
        .map_err(edge_error)
}

pub async fn view_of_job(state: &EdgeState, job: Job) -> Result<GqlJobView> {
    let parent = parent_of(&state.store, &job).await?;
    let tree = JobTree::rooted_at(&state.store, job.id())
        .await
        .map_err(edge_error)?;
    let refusals = refusals_of(state, std::iter::once(&job).chain(tree.jobs())).await?;
    Ok(GqlJobView {
        job: Arc::new(job),
        parent,
        tree: Arc::new(tree),
        refusals: Arc::new(refusals),
    })
}

pub async fn my_job_view(state: &EdgeState, job: Job) -> Result<GqlMyJobView> {
    let parent = parent_of(&state.store, &job).await?;
    let quota = refusals_of(state, std::iter::once(&job))
        .await?
        .for_job(&job);
    Ok(GqlMyJobView {
        job: Arc::new(job),
        parent,
        quota,
    })
}

pub async fn parent_of(store: &PgStore, job: &Job) -> Result<Option<Arc<Job>>> {
    let Some(parent_id) = job.parent_job_id() else {
        return Ok(None);
    };
    Ok(JobReader::load(store, parent_id)
        .await
        .map_err(edge_error)?
        .map(Arc::new))
}

pub async fn summary_views(state: &EdgeState, jobs: Vec<Job>) -> Result<Vec<GqlJobSummaryView>> {
    let parents = parents_of(&state.store, &jobs).await?;
    let refusals = refusals_of(state, &jobs).await?;
    Ok(jobs
        .into_iter()
        .map(|job| GqlJobSummaryView {
            parent: job
                .parent_job_id()
                .and_then(|id| parents.get(&id.as_uuid()).cloned()),
            quota: refusals.for_job(&job),
            job: Arc::new(job),
        })
        .collect())
}

pub async fn parents_of(store: &PgStore, jobs: &[Job]) -> Result<HashMap<Uuid, Arc<Job>>> {
    let ids: Vec<Uuid> = jobs
        .iter()
        .filter_map(|job| job.parent_job_id().map(|id| id.as_uuid()))
        .collect();
    if ids.is_empty() {
        return Ok(HashMap::new());
    }
    let loaded = store.load_batch(&ids).await.map_err(edge_error)?;
    Ok(loaded
        .into_iter()
        .map(|parent| (parent.id().as_uuid(), Arc::new(parent)))
        .collect())
}

pub async fn fleet_views(
    state: &EdgeState,
    runner_type: Option<&str>,
) -> Result<Vec<GqlRunnerTypeView>> {
    let watched = runner_type
        .map(RunnerTypeKey::new)
        .transpose()
        .map_err(edge_error)?;
    let service_default = bc_jobs::domain::fleet::run_duration::MaxRunDuration::from_delta(
        state.jobs.limits.max_run_duration(),
    )
    .map_err(edge_error)?;
    crate::app::fleet::views(
        &state.store,
        watched.as_ref(),
        state.jobs.retirement_window(),
        service_default,
    )
    .await
    .map_err(edge_error)
    .map(|views| views.into_iter().map(view_of).collect())
}
