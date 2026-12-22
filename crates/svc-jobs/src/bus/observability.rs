//! What the service publishes about the integration commands it discarded.
//!
//! A command the service can never act on — its value is one the store refuses
//! as data on every attempt — is terminated, not redelivered for ever. But the
//! drop is a loss: the producer that sent it gets no outcome. A warning line is
//! not an answer to that: nothing alerts on it and nothing counts it. The
//! counter below is the first-class signal.

use metrics::{counter, describe_counter};

use super::Verb;

pub const COMMANDS_DISCARDED_TOTAL: &str = "jobs_commands_discarded_total";

impl Verb {
    const ALL: [Self; 4] = [Self::Create, Self::Cancel, Self::Finish, Self::Fail];

    fn label(self) -> &'static str {
        match self {
            Self::Create => "create",
            Self::Cancel => "cancel",
            Self::Finish => "finish",
            Self::Fail => "fail",
        }
    }
}

/// Called once, where the bus consumers are spawned — never from a consumer,
/// which restarts under supervision and would re-describe on every restart.
pub fn describe() {
    describe_counter!(
        COMMANDS_DISCARDED_TOTAL,
        "Integration commands this service terminated without acting on them and without an \
         answer to their producer, because the store refuses a value they carry, by verb. A \
         command the domain refused, or answered by a rejection, is not counted here"
    );
    // A series that has never fired must still exist, or an alert on it stays
    // silent in exactly the case it is written for.
    for verb in Verb::ALL {
        counter!(COMMANDS_DISCARDED_TOTAL, "verb" => verb.label()).absolute(0);
    }
}

pub fn discarded(verb: Verb) {
    counter!(COMMANDS_DISCARDED_TOTAL, "verb" => verb.label()).increment(1);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_verb_carries_a_bounded_label_of_its_own() {
        // Given: every verb a command consumer settles
        let labels: Vec<&str> = Verb::ALL.iter().map(|verb| verb.label()).collect();
        // When/Then: each one has its own series, and no wire value ever reaches a label
        assert_eq!(labels, vec!["create", "cancel", "finish", "fail"]);
    }
}
