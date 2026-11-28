use crate::domain::directory::{AgentId, AgentState};
use crate::domain::ids::RunId;
use crate::domain::keys::RunnerTypeKey;
use crate::domain::quota::{RefusedPlaces, TreePlace};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryEntry {
    pub agent_id: AgentId,
    pub run_id: RunId,
    pub runner_type: RunnerTypeKey,
    pub state: AgentState,
    pub has_inbox: bool,
    pub declares_restart: bool,
    pub holds_saved_state: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartObstacles {
    pub runner_type_retired: bool,
    pub parent_job_terminal: bool,
    pub restart_job_live: bool,
    /// Where the restart Job would stand: a Job with no parent when the Job of
    /// the agent's Run is its own parent.
    pub place: TreePlace,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestartStanding {
    Running,
    NoSavedState,
    ParentJobTerminal,
    RestartInFlight,
    TypeRetired,
    QuotaExhausted,
    Allowed,
}

impl RestartStanding {
    pub fn is_allowed(self) -> bool {
        self == Self::Allowed
    }
}

impl DirectoryEntry {
    pub fn can_restart(&self) -> bool {
        self.declares_restart && self.holds_saved_state
    }

    pub fn mail_address(&self) -> Option<AgentId> {
        self.has_inbox.then_some(self.agent_id)
    }

    pub fn is_listed(&self) -> bool {
        match self.state {
            AgentState::Running => true,
            AgentState::Finished => self.can_restart(),
        }
    }

    /// The standing the stored facts give, before quota. A restart wake is
    /// decided on it: the restart Job it starts meets quota at its creation
    /// (`restart_job`), which then drops the wake and leaves the mail unread.
    pub fn restart_standing(&self, obstacles: RestartObstacles) -> RestartStanding {
        match self.state {
            AgentState::Running => RestartStanding::Running,
            AgentState::Finished if !self.can_restart() => RestartStanding::NoSavedState,
            AgentState::Finished if obstacles.parent_job_terminal => {
                RestartStanding::ParentJobTerminal
            }
            AgentState::Finished if obstacles.restart_job_live => RestartStanding::RestartInFlight,
            AgentState::Finished if obstacles.runner_type_retired => RestartStanding::TypeRetired,
            AgentState::Finished => RestartStanding::Allowed,
        }
    }

    /// The standing a sender or a reader of the directory is told now: the
    /// stored facts, then quota. `quota` is where quota refuses a new Job for
    /// the user of the Tree — every agent of a Tree works for that one user.
    pub fn restart_standing_under(
        &self,
        obstacles: RestartObstacles,
        quota: RefusedPlaces,
    ) -> RestartStanding {
        match self.restart_standing(obstacles) {
            RestartStanding::Allowed if quota.refuses(obstacles.place) => {
                RestartStanding::QuotaExhausted
            }
            standing => standing,
        }
    }

    pub fn restartable_now(
        &self,
        obstacles: RestartObstacles,
        quota: RefusedPlaces,
    ) -> Option<bool> {
        match self.restart_standing_under(obstacles, quota) {
            RestartStanding::Running => None,
            standing => Some(standing.is_allowed()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::quota::{QuotaEnforcement, QuotaMode, QuotaStanding};
    use crate::fixtures::{run_id, ts, user};
    use uuid::Uuid;

    fn entry(state: AgentState, declares_restart: bool, holds_saved_state: bool) -> DirectoryEntry {
        DirectoryEntry {
            agent_id: AgentId::new(Uuid::now_v7()),
            run_id: run_id(),
            runner_type: RunnerTypeKey::new("analyst").unwrap(),
            state,
            has_inbox: true,
            declares_restart,
            holds_saved_state,
        }
    }

    const CLEAR: RestartObstacles = RestartObstacles {
        runner_type_retired: false,
        parent_job_terminal: false,
        restart_job_live: false,
        place: TreePlace::Top,
    };

    #[test]
    fn a_running_agent_is_listed_and_a_finished_one_only_when_it_can_restart() {
        assert!(entry(AgentState::Running, false, false).is_listed());
        assert!(entry(AgentState::Finished, true, true).is_listed());
        assert!(!entry(AgentState::Finished, true, false).is_listed());
        assert!(!entry(AgentState::Finished, false, true).is_listed());
    }

    #[test]
    fn a_finished_agent_is_restartable_now_unless_its_type_is_retired_or_its_parent_ended() {
        let finished = entry(AgentState::Finished, true, true);
        assert_eq!(
            finished.restartable_now(CLEAR, RefusedPlaces::NONE),
            Some(true)
        );
        assert_eq!(
            finished.restartable_now(
                RestartObstacles {
                    runner_type_retired: true,
                    ..CLEAR
                },
                RefusedPlaces::NONE
            ),
            Some(false)
        );
        assert_eq!(
            finished.restartable_now(
                RestartObstacles {
                    parent_job_terminal: true,
                    ..CLEAR
                },
                RefusedPlaces::NONE
            ),
            Some(false)
        );
        assert_eq!(
            finished.restartable_now(
                RestartObstacles {
                    restart_job_live: true,
                    ..CLEAR
                },
                RefusedPlaces::NONE
            ),
            Some(false)
        );
        assert_eq!(
            entry(AgentState::Running, true, true).restartable_now(CLEAR, RefusedPlaces::NONE),
            None
        );
    }

    #[test]
    fn a_live_restart_job_stands_before_a_retired_type_and_after_an_ended_parent() {
        let finished = entry(AgentState::Finished, true, true);
        let live_and_retired = RestartObstacles {
            runner_type_retired: true,
            restart_job_live: true,
            ..CLEAR
        };
        assert_eq!(
            finished.restart_standing(live_and_retired),
            RestartStanding::RestartInFlight
        );
        assert_eq!(
            finished.restart_standing(RestartObstacles {
                parent_job_terminal: true,
                ..live_and_retired
            }),
            RestartStanding::ParentJobTerminal
        );
    }

    #[test]
    fn a_missing_saved_state_stands_before_every_other_obstacle() {
        let everything = RestartObstacles {
            runner_type_retired: true,
            parent_job_terminal: true,
            restart_job_live: true,
            place: TreePlace::Top,
        };
        let without_saved_state = entry(AgentState::Finished, true, false);
        assert_eq!(
            without_saved_state.restart_standing(everything),
            RestartStanding::NoSavedState
        );
        assert_eq!(
            without_saved_state.restart_standing(CLEAR),
            RestartStanding::NoSavedState
        );
    }

    #[test]
    fn only_an_agent_with_an_inbox_has_a_mail_address_and_it_is_its_agent_id() {
        let mut with_inbox = entry(AgentState::Running, false, false);
        assert_eq!(with_inbox.mail_address(), Some(with_inbox.agent_id));
        with_inbox.has_inbox = false;
        assert_eq!(with_inbox.mail_address(), None);
    }

    fn blocked_in(mode: QuotaMode) -> RefusedPlaces {
        QuotaEnforcement::on(mode).refused_places(
            Some(&user()),
            QuotaStanding::Listed {
                blocked_until: ts(200),
            },
            ts(100),
        )
    }

    #[test]
    fn quota_keeps_a_finished_agent_from_restarting_at_the_places_its_mode_refuses() {
        // Given: a finished agent that could restart, at the top of its Tree and as a child
        let finished = entry(AgentState::Finished, true, true);
        let child = RestartObstacles {
            place: TreePlace::Child,
            ..CLEAR
        };
        // When: its user is blocked in STOP_NEW_TOP_JOBS, then in STOP_NEW_JOBS
        let top_only = blocked_in(QuotaMode::StopNewTopJobs);
        let every_place = blocked_in(QuotaMode::StopNewJobs);
        // Then: the top agent is not restartable now, the child is until children are refused too
        assert_eq!(finished.restartable_now(CLEAR, top_only), Some(false));
        assert_eq!(
            finished.restart_standing_under(CLEAR, top_only),
            RestartStanding::QuotaExhausted
        );
        assert_eq!(finished.restartable_now(child, top_only), Some(true));
        assert_eq!(finished.restartable_now(child, every_place), Some(false));
        // Then: and a running agent stays running whatever quota says
        assert_eq!(
            entry(AgentState::Running, true, true).restartable_now(CLEAR, every_place),
            None
        );
    }

    #[test]
    fn quota_stands_after_every_stored_obstacle_and_never_hides_one() {
        let finished = entry(AgentState::Finished, true, true);
        let blocked = blocked_in(QuotaMode::StopNewJobs);
        for (obstacles, standing) in [
            (
                RestartObstacles {
                    runner_type_retired: true,
                    ..CLEAR
                },
                RestartStanding::TypeRetired,
            ),
            (
                RestartObstacles {
                    restart_job_live: true,
                    ..CLEAR
                },
                RestartStanding::RestartInFlight,
            ),
            (
                RestartObstacles {
                    parent_job_terminal: true,
                    ..CLEAR
                },
                RestartStanding::ParentJobTerminal,
            ),
        ] {
            assert_eq!(
                finished.restart_standing_under(obstacles, blocked),
                standing
            );
            assert_eq!(finished.restart_standing(obstacles), standing);
        }
        assert_eq!(finished.restart_standing(CLEAR), RestartStanding::Allowed);
        assert_eq!(
            finished.restart_standing_under(CLEAR, RefusedPlaces::NONE),
            RestartStanding::Allowed
        );
    }
}
