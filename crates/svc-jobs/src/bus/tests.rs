use br_core_integration::MessageOutcome;

use super::{Verb, settle};
use crate::error::ServiceError;

#[test]
fn a_command_the_store_refuses_as_data_is_terminated_not_acknowledged_or_redelivered() {
    // Given: a command whose value the store refused as data
    let outcome = Err(ServiceError::Unstorable("sqlstate 22P05".to_owned()));
    // When: the delivery is settled
    // Then: it is terminated — a redelivery would be refused again, for ever, and an
    // acknowledgement would read as a command acted on
    assert!(matches!(settle(Verb::Fail, outcome), MessageOutcome::Term));
}

#[test]
fn a_command_that_met_an_infrastructure_fault_or_a_race_is_still_redelivered() {
    for outcome in [
        Err(ServiceError::Infra("pool timed out".to_owned())),
        Err(ServiceError::write_race()),
    ] {
        assert!(matches!(
            settle(Verb::Create, outcome),
            MessageOutcome::Nak(None)
        ));
    }
}

#[test]
fn a_command_acted_on_or_refused_by_the_domain_is_acknowledged() {
    assert!(matches!(settle(Verb::Finish, Ok(())), MessageOutcome::Ack));
    assert!(matches!(
        settle(Verb::Cancel, Err(ServiceError::JobNotFound)),
        MessageOutcome::Ack
    ));
}
