use crate::domain::actions::Availability;
use crate::domain::job::Job;
use crate::domain::job::parenting::ParentContext;
use crate::domain::quota::RefusedPlaces;
use crate::event::job::JobEvent;
use crate::event::job_facts::JobAffordancesChanged;

pub fn predecessor_affordances_changed(settled_successor: &Job) -> Option<JobEvent> {
    let predecessor_job_id = settled_successor.predecessor_job_id()?;
    settled_successor.is_terminal().then(|| {
        JobEvent::JobAffordancesChanged(JobAffordancesChanged {
            job_id: predecessor_job_id,
            caused_by_job_id: Some(settled_successor.id()),
        })
    })
}

pub fn descendant_affordances_changed(settled_parent: &Job, children: &[Job]) -> Vec<JobEvent> {
    if !settled_parent.is_terminal() {
        return vec![];
    }
    children
        .iter()
        .filter(|child| child.is_terminal())
        .map(|child| {
            JobEvent::JobAffordancesChanged(JobAffordancesChanged {
                job_id: child.id(),
                caused_by_job_id: Some(settled_parent.id()),
            })
        })
        .collect()
}

/// When the entry of a user changes, or the instant it names passes: the
/// Jobs of that user whose manual retry quota alone may open or close — those
/// that every other reason leaves retryable. `parent_of` gives the loaded
/// parent of a child; a child whose parent is not given is left out.
pub fn quota_affordances_changed<'a>(
    candidates: &'a [Job],
    parent_of: impl Fn(&Job) -> Option<&'a Job>,
) -> Vec<JobEvent> {
    candidates
        .iter()
        .filter(|job| {
            let parent = ParentContext::of(parent_of(job));
            matches!(
                job.can_manual_retry(parent, RefusedPlaces::NONE),
                Ok(Availability::Available)
            )
        })
        .map(|job| {
            JobEvent::JobAffordancesChanged(JobAffordancesChanged {
                job_id: job.id(),
                caused_by_job_id: None,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::job::resolution::{JobFailureCause, JobResolution};
    use crate::fixtures::{JobBuilder, RunBuilder, job_id, resolution_id, ts};

    #[test]
    fn a_settling_successor_flips_its_predecessors_affordances() {
        // Given: a manual-retry successor that has just reached a terminal state
        let predecessor = job_id();
        let successor = JobBuilder::new()
            .with_predecessor(predecessor)
            .with_resolution(JobResolution::completed(resolution_id(), ts(30)))
            .build();
        // When: the policy reacts
        let pushed = predecessor_affordances_changed(&successor);
        // Then: the predecessor is told its delete action just opened, with no state change
        match pushed {
            Some(JobEvent::JobAffordancesChanged(fact)) => {
                assert_eq!(fact.job_id, predecessor);
                assert_eq!(fact.caused_by_job_id, Some(successor.id()));
            }
            other => panic!("expected an affordance change, got {other:?}"),
        }
    }

    #[test]
    fn a_live_successor_flips_nothing_yet() {
        // Given: a successor still running
        let successor = JobBuilder::new()
            .with_predecessor(job_id())
            .with_run(RunBuilder::new(1).started(ts(5)).build())
            .build();
        // When/Then: the predecessor's affordances are unchanged
        assert_eq!(predecessor_affordances_changed(&successor), None);
    }

    #[test]
    fn a_job_with_no_predecessor_flips_nothing() {
        // Given: a job that is nobody's successor
        let job = JobBuilder::new()
            .with_resolution(JobResolution::completed(resolution_id(), ts(30)))
            .build();
        // When/Then: no affordance push is owed to anyone
        assert_eq!(predecessor_affordances_changed(&job), None);
    }

    fn failed(parent: Option<&Job>) -> Job {
        let builder = JobBuilder::new().with_resolution(
            JobResolution::failed(
                resolution_id(),
                ts(30),
                JobFailureCause::DeclaredByOwner,
                None,
            )
            .unwrap(),
        );
        match parent {
            Some(parent) => builder.with_parent(parent.id()).build(),
            None => builder.build(),
        }
    }

    #[test]
    fn a_settling_parent_flips_the_affordances_of_its_already_terminal_children() {
        // Given: a parent that resolves after a child of its own had already failed
        let parent = failed(None);
        let child = failed(Some(&parent));
        // When: the parent settles
        let pushed = descendant_affordances_changed(&parent, std::slice::from_ref(&child));
        // Then: the child is told its retry closed, without any state change of its own
        match pushed.as_slice() {
            [JobEvent::JobAffordancesChanged(fact)] => {
                assert_eq!(fact.job_id, child.id());
                assert_eq!(fact.caused_by_job_id, Some(parent.id()));
            }
            other => panic!("expected one affordance change, got {other:?}"),
        }
    }

    #[test]
    fn a_live_child_is_left_to_the_cancellation_cascade() {
        // Given: a settled parent with one live child, which the cascade will cancel
        let parent = failed(None);
        let live = JobBuilder::new()
            .with_parent(parent.id())
            .with_run(RunBuilder::new(1).started(ts(5)).build())
            .build();
        // When: the parent settles
        // Then: no affordance push — the child's own state change carries the news
        assert!(descendant_affordances_changed(&parent, &[live]).is_empty());
    }

    #[test]
    fn a_parent_still_running_flips_nothing_for_its_children() {
        // Given: a parent still executing above an already-failed child
        let parent = JobBuilder::new()
            .with_run(RunBuilder::new(1).started(ts(5)).build())
            .build();
        let child = failed(Some(&parent));
        // When/Then: the retry stays open, so nothing is pushed
        assert!(descendant_affordances_changed(&parent, &[child]).is_empty());
    }

    fn failed_for_quota() -> JobBuilder {
        JobBuilder::new()
            .with_run(
                RunBuilder::new(1)
                    .started(ts(5))
                    .failed(
                        ts(20),
                        crate::domain::run::failure::RunFailureKind::Permanent,
                    )
                    .build(),
            )
            .with_resolution(
                JobResolution::failed(
                    resolution_id(),
                    ts(30),
                    JobFailureCause::DeclaredByOwner,
                    None,
                )
                .unwrap(),
            )
    }

    #[test]
    fn a_quota_change_flips_only_the_failed_jobs_that_nothing_else_keeps_from_a_retry() {
        // Given: a retryable FAILED Job, a completed Job and a FAILED Job already retried
        let retryable = failed_for_quota().build();
        let completed = JobBuilder::new()
            .with_resolution(JobResolution::completed(resolution_id(), ts(30)))
            .build();
        let retried = failed_for_quota()
            .manually_retried_by(job_id(), false)
            .build();
        let candidates = [retryable.clone(), completed, retried];
        // When: the entry of their user changes
        let pushed = quota_affordances_changed(&candidates, |_| None);
        // Then: only the retryable one is told its affordances changed, with no cause Job
        assert_eq!(
            pushed,
            vec![JobEvent::JobAffordancesChanged(JobAffordancesChanged {
                job_id: retryable.id(),
                caused_by_job_id: None,
            })]
        );
    }

    #[test]
    fn a_failed_child_whose_parent_is_not_given_is_left_out() {
        let child = failed_for_quota().with_parent(job_id()).build();
        assert!(quota_affordances_changed(std::slice::from_ref(&child), |_| None).is_empty());
    }
}
