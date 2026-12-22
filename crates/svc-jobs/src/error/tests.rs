use std::borrow::Cow;
use std::error::Error;
use std::fmt;

use bc_jobs::ports::PortError;
use sqlx::error::{DatabaseError, ErrorKind};

use super::ServiceError;
use crate::db::hydrate::{outbox_unavailable, unavailable};

/// A database refusal carrying only its SQLSTATE: the one thing the
/// classification reads.
#[derive(Debug)]
struct Refused(&'static str);

impl fmt::Display for Refused {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "sqlstate {}", self.0)
    }
}

impl Error for Refused {}

impl DatabaseError for Refused {
    fn message(&self) -> &str {
        "refused"
    }

    fn code(&self) -> Option<Cow<'_, str>> {
        Some(Cow::Borrowed(self.0))
    }

    fn as_error(&self) -> &(dyn Error + Send + Sync + 'static) {
        self
    }

    fn as_error_mut(&mut self) -> &mut (dyn Error + Send + Sync + 'static) {
        self
    }

    fn into_error(self: Box<Self>) -> Box<dyn Error + Send + Sync + 'static> {
        self
    }

    fn kind(&self) -> ErrorKind {
        ErrorKind::Other
    }
}

fn refused(sqlstate: &'static str) -> sqlx::Error {
    sqlx::Error::Database(Box::new(Refused(sqlstate)))
}

/// 22021: a NUL in a `text` value. 22P05: a NUL in a `jsonb` string. 22008: a
/// timestamp out of PostgreSQL's range.
const DATA_EXCEPTIONS: [&str; 3] = ["22021", "22P05", "22008"];

#[test]
fn a_value_the_database_refuses_as_data_is_permanent() {
    for sqlstate in DATA_EXCEPTIONS {
        // Given: a statement whose value PostgreSQL refused as data
        // When: the failure is classified
        let error = ServiceError::from(refused(sqlstate));
        // Then: it is a permanent refusal, never an infrastructure fault to retry
        assert!(
            matches!(error, ServiceError::Unstorable(_)),
            "{sqlstate}: {error:?}"
        );
        assert!(!error.is_transient(), "{sqlstate}");
    }
}

#[test]
fn a_data_refusal_through_a_port_stays_permanent() {
    for sqlstate in DATA_EXCEPTIONS {
        // Given: an adapter that read the refusal through the port funnel
        let port = unavailable(refused(sqlstate));
        assert!(
            matches!(port, PortError::Unstorable { .. }),
            "{sqlstate}: {port:?}"
        );
        // When/Then: the service reads it as the same permanent refusal
        assert!(matches!(
            ServiceError::from(port),
            ServiceError::Unstorable(_)
        ));
    }
}

#[test]
fn a_lost_race_and_a_database_that_is_down_are_still_retried() {
    // Given: a deadlock, a serialization failure, an admin shutdown, an exhausted pool
    // When/Then: each one keeps the classification it had: a later attempt may succeed
    assert!(ServiceError::from(refused("40P01")).is_write_race());
    assert!(ServiceError::from(refused("40001")).is_write_race());
    assert!(matches!(
        ServiceError::from(refused("57P01")),
        ServiceError::Infra(_)
    ));
    assert!(matches!(
        ServiceError::from(sqlx::Error::PoolTimedOut),
        ServiceError::Infra(_)
    ));
    assert!(matches!(
        unavailable(refused("57P01")),
        PortError::Unavailable { .. }
    ));
}

#[test]
fn an_outbox_staging_refused_as_data_is_permanent() {
    // Given: the outbox refusing the integration event it was asked to stage
    let staged = br_util_nats_fabric::OutboxStoreError::Sql(refused("22P05"));
    // When/Then: it is the same permanent refusal as any other write
    assert!(matches!(
        ServiceError::from(staged),
        ServiceError::Unstorable(_)
    ));
    let down = br_util_nats_fabric::OutboxStoreError::Sql(refused("57P01"));
    assert!(matches!(ServiceError::from(down), ServiceError::Infra(_)));
}

#[test]
fn a_lost_race_while_staging_in_the_outbox_stays_contention() {
    // Given: the outbox losing a serialization race, and a deadlock, while staging an event
    for sqlstate in ["40001", "40P01"] {
        let staged = br_util_nats_fabric::OutboxStoreError::Sql(refused(sqlstate));
        // When/Then: it is retried as the write race it is, not read as the database down
        assert!(ServiceError::from(staged).is_write_race(), "{sqlstate}");
    }
}

#[test]
fn an_outbox_statement_through_the_port_funnel_is_classified_like_any_other() {
    // Given: a doorbell staging its event through the port funnel
    let classified = |sqlstate| {
        outbox_unavailable(br_util_nats_fabric::OutboxStoreError::Sql(refused(
            sqlstate,
        )))
    };
    // When/Then: data stays permanent, a race stays a race, a database down stays unavailable
    assert!(matches!(classified("22P05"), PortError::Unstorable { .. }));
    assert!(matches!(
        classified("40001"),
        PortError::ConcurrentModification
    ));
    assert!(matches!(classified("57P01"), PortError::Unavailable { .. }));
}
