use super::*;
use crate::domain::directory::AgentState;
use crate::domain::keys::RunnerTypeKey;
use crate::domain::quota::{RefusedPlaces, TreePlace};
use crate::fixtures::{job_id, run_id};
use uuid::Uuid;

#[test]
fn a_refused_restart_names_its_wire_code_and_words() {
    let refused = RefusedRestart {
        address: AgentId::new(uuid::Uuid::now_v7()),
        reason: RestartRefusal::TypeRetired,
    };
    assert_eq!(refused.code(), "restart_refused_type_retired");
    assert!(refused.message().contains("retired runner type"));
    let quota = RefusedRestart {
        reason: RestartRefusal::QuotaExhausted,
        ..refused
    };
    assert_eq!(quota.code(), "quota_exhausted");
    assert!(quota.message().contains("quota"));
}

fn held(
    tree: JobId,
    state: AgentState,
    can_restart: bool,
    obstacles: RestartObstacles,
) -> AddressStanding {
    AddressStanding::Held(HeldAddress {
        entry: DirectoryEntry {
            agent_id: AgentId::new(Uuid::now_v7()),
            run_id: run_id(),
            runner_type: RunnerTypeKey::new("analyst").unwrap(),
            state,
            has_inbox: true,
            declares_restart: can_restart,
            holds_saved_state: can_restart,
        },
        initial_job_id: tree,
        obstacles,
    })
}

const CLEAR: RestartObstacles = RestartObstacles {
    runner_type_retired: false,
    parent_job_terminal: false,
    restart_job_live: false,
    place: TreePlace::Top,
};

fn to(kind: RecipientKind, standing: AddressStanding) -> Recipient {
    Recipient {
        address: AgentId::new(Uuid::now_v7()),
        kind,
        standing,
    }
}

fn reasons(result: Result<Deliveries, MailRefusal>) -> Vec<BadAddressReason> {
    match result {
        Err(MailRefusal::BadAddresses(bad)) => bad.iter().map(|b| b.reason).collect(),
        other => panic!("expected bad addresses, got {other:?}"),
    }
}

#[test]
fn a_running_agent_of_the_tree_receives_the_mail_and_its_live_run_is_rung() {
    let tree = job_id();
    let recipient = to(
        RecipientKind::Direct,
        held(tree, AgentState::Running, false, CLEAR),
    );
    let Deliveries(plan) = decide_deliveries(tree, &[recipient], RefusedPlaces::NONE).unwrap();
    assert!(plan[0].rings_live_run);
    assert_eq!(plan[0].refused_restart, None);
}

#[test]
fn one_bad_recipient_refuses_the_whole_mail_and_names_every_bad_address() {
    let tree = job_id();
    let good = to(
        RecipientKind::Direct,
        held(tree, AgentState::Running, false, CLEAR),
    );
    let other_tree = to(
        RecipientKind::Direct,
        held(job_id(), AgentState::Running, false, CLEAR),
    );
    let unknown = to(RecipientKind::Cc, AddressStanding::Unknown);
    let removed = to(RecipientKind::Direct, AddressStanding::Removed);
    let result = decide_deliveries(
        tree,
        &[good, other_tree, unknown, removed],
        RefusedPlaces::NONE,
    );
    assert_eq!(
        reasons(result),
        vec![
            BadAddressReason::OtherTree,
            BadAddressReason::RecipientUnknown,
            BadAddressReason::RecipientRemoved
        ]
    );
}

#[test]
fn a_finished_agent_that_cannot_restart_refuses_a_direct_and_a_cc_recipient_alike() {
    let tree = job_id();
    for kind in [RecipientKind::Direct, RecipientKind::Cc] {
        let recipient = to(kind, held(tree, AgentState::Finished, false, CLEAR));
        assert_eq!(
            reasons(decide_deliveries(tree, &[recipient], RefusedPlaces::NONE)),
            vec![BadAddressReason::RecipientCannotRestart]
        );
    }
}

#[test]
fn a_finished_agent_under_a_terminal_parent_refuses_even_when_its_type_is_retired() {
    let tree = job_id();
    let both = RestartObstacles {
        runner_type_retired: true,
        parent_job_terminal: true,
        ..CLEAR
    };
    let recipient = to(
        RecipientKind::Direct,
        held(tree, AgentState::Finished, true, both),
    );
    assert_eq!(
        reasons(decide_deliveries(tree, &[recipient], RefusedPlaces::NONE)),
        vec![BadAddressReason::RecipientCannotRestart]
    );
}

#[test]
fn a_live_restart_job_accepts_a_mail_or_a_cc_notice_rings_its_run_and_starts_no_other_restart() {
    let tree = job_id();
    let in_flight = RestartObstacles {
        restart_job_live: true,
        ..CLEAR
    };
    for kind in [RecipientKind::Direct, RecipientKind::Cc] {
        let recipient = to(kind, held(tree, AgentState::Finished, true, in_flight));
        let Deliveries(plan) = decide_deliveries(tree, &[recipient], RefusedPlaces::NONE).unwrap();
        assert!(
            plan[0].rings_live_run,
            "a {kind:?} recipient whose restart Job is live rings the restart Run"
        );
        assert!(!plan[0].starts_restart, "{kind:?} starts no second restart");
        assert_eq!(plan[0].refused_restart, None, "{kind:?}");
    }
}

#[test]
fn a_retired_type_delivers_the_mail_unread_and_names_the_refused_restart_for_a_direct_recipient() {
    let tree = job_id();
    let retired = RestartObstacles {
        runner_type_retired: true,
        ..CLEAR
    };
    let direct = to(
        RecipientKind::Direct,
        held(tree, AgentState::Finished, true, retired),
    );
    let cc = to(
        RecipientKind::Cc,
        held(tree, AgentState::Finished, true, retired),
    );
    let direct_address = direct.address;
    let Deliveries(plan) = decide_deliveries(tree, &[direct, cc], RefusedPlaces::NONE).unwrap();
    assert!(!plan[0].rings_live_run);
    assert_eq!(
        plan[0].refused_restart,
        Some(RefusedRestart {
            address: direct_address,
            reason: RestartRefusal::TypeRetired,
        })
    );
    assert_eq!(plan[1].refused_restart, None);
}

#[test]
fn a_finished_restartable_agent_with_no_obstacle_receives_the_mail_unread() {
    let tree = job_id();
    let recipient = to(
        RecipientKind::Direct,
        held(tree, AgentState::Finished, true, CLEAR),
    );
    let Deliveries(plan) = decide_deliveries(tree, &[recipient], RefusedPlaces::NONE).unwrap();
    assert!(!plan[0].rings_live_run);
    assert!(plan[0].starts_restart);
    assert_eq!(plan[0].refused_restart, None);
}

#[test]
fn a_cc_notice_never_starts_a_restart() {
    let tree = job_id();
    let recipient = to(
        RecipientKind::Cc,
        held(tree, AgentState::Finished, true, CLEAR),
    );
    let Deliveries(plan) = decide_deliveries(tree, &[recipient], RefusedPlaces::NONE).unwrap();
    assert!(!plan[0].starts_restart);
}

mod quota {
    use chrono::TimeDelta;

    use super::*;
    use crate::domain::quota::{QuotaEnforcement, QuotaMode, QuotaStanding};
    use crate::fixtures::{ts, user};

    fn blocked(mode: QuotaMode) -> RefusedPlaces {
        QuotaEnforcement::on(mode).refused_places(
            Some(&user()),
            QuotaStanding::Listed {
                blocked_until: ts(0) + TimeDelta::days(1),
            },
            ts(0),
        )
    }

    fn mail_to_finished(mode: QuotaMode, place: TreePlace, retired: bool) -> Delivery {
        let tree = job_id();
        let obstacles = RestartObstacles {
            runner_type_retired: retired,
            place,
            ..CLEAR
        };
        let direct = to(
            RecipientKind::Direct,
            held(tree, AgentState::Finished, true, obstacles),
        );
        let Deliveries(plan) = decide_deliveries(tree, &[direct], blocked(mode)).unwrap();
        plan[0]
    }

    #[test]
    fn a_blocked_user_s_top_agent_does_not_restart_and_the_mail_names_quota_exhausted() {
        // Given: a finished agent whose Job is its own parent, its user blocked
        // When: a direct mail reaches it in the default mode
        let delivery = mail_to_finished(QuotaMode::StopNewTopJobs, TreePlace::Top, false);
        // Then: the mail is delivered unread, no restart starts, the refusal says quota
        assert!(!delivery.starts_restart);
        assert!(!delivery.rings_live_run);
        assert_eq!(
            delivery.refused_restart.map(|refused| refused.code()),
            Some("quota_exhausted")
        );
    }

    #[test]
    fn a_child_agent_restarts_in_the_default_mode_and_not_in_stop_new_jobs() {
        let default = mail_to_finished(QuotaMode::StopNewTopJobs, TreePlace::Child, false);
        assert!(default.starts_restart);
        assert_eq!(default.refused_restart, None);
        for mode in [QuotaMode::StopNewJobs, QuotaMode::StopAndCancel] {
            let refused = mail_to_finished(mode, TreePlace::Child, false);
            assert!(!refused.starts_restart, "{mode:?}");
            assert_eq!(
                refused.refused_restart.map(|refused| refused.code()),
                Some("quota_exhausted"),
                "{mode:?}"
            );
        }
    }

    #[test]
    fn a_retired_type_is_named_before_quota() {
        let delivery = mail_to_finished(QuotaMode::StopNewJobs, TreePlace::Top, true);
        assert_eq!(
            delivery.refused_restart.map(|refused| refused.code()),
            Some("restart_refused_type_retired")
        );
    }
}
