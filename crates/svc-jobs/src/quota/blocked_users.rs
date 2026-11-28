use async_nats::jetstream::kv::Store;
use async_trait::async_trait;
use bc_jobs::domain::ids::KnownUserId;
use bc_jobs::domain::quota::QuotaStanding;
use bc_jobs::ports::PortError;
use bc_jobs::ports::quota::QuotaRegister;
use contract_jobs::quota::{QuotaBlock, quota_blocked_key};
use contract_jobs::runner::WIRE_VERSION;

use crate::runner_transport::transport_error;

#[derive(Clone)]
pub struct BlockedUsers {
    store: Store,
}

impl BlockedUsers {
    pub fn new(store: Store) -> Self {
        Self { store }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }
}

#[async_trait]
impl QuotaRegister for BlockedUsers {
    async fn standing_of(&self, user_id: KnownUserId) -> Result<QuotaStanding, PortError> {
        let key = quota_blocked_key(user_id.as_uuid());
        let entry = self.store.get(&key).await.map_err(transport_error)?;
        Ok(match entry {
            None => QuotaStanding::Unlisted,
            Some(value) => standing_of_entry(&key, &value),
        })
    }
}

/// The standing an entry of the bucket gives its user. An entry Jobs cannot
/// read blocks nobody, and says so in the logs.
pub fn standing_of_entry(key: &str, value: &[u8]) -> QuotaStanding {
    match serde_json::from_slice::<QuotaBlock>(value) {
        Ok(block) if block.version == WIRE_VERSION => QuotaStanding::Listed {
            blocked_until: block.blocked_until,
        },
        Ok(block) => {
            tracing::warn!(
                key = %key,
                version = block.version,
                "a blocked users entry of a version this service does not read blocks nobody"
            );
            QuotaStanding::Unreadable
        }
        Err(error) => {
            tracing::warn!(
                key = %key,
                error = %error,
                "a blocked users entry this service cannot read blocks nobody"
            );
            QuotaStanding::Unreadable
        }
    }
}

#[cfg(test)]
mod tests {
    use chrono::{TimeZone, Utc};

    use super::*;

    #[test]
    fn an_entry_of_version_1_lists_its_user_until_its_instant() {
        let standing = standing_of_entry(
            "k",
            br#"{"version":1,"blocked_until":"2026-12-03T07:00:00Z"}"#,
        );
        assert_eq!(
            standing,
            QuotaStanding::Listed {
                blocked_until: Utc.with_ymd_and_hms(2026, 12, 3, 7, 0, 0).unwrap()
            }
        );
    }

    #[test]
    fn an_entry_that_is_not_a_quota_block_or_of_another_version_is_unreadable() {
        for value in [
            &b"not json"[..],
            br#"{"blocked":true}"#,
            br#"{"version":1,"blocked_until":"tomorrow"}"#,
            br#"{"version":2,"blocked_until":"2026-12-03T07:00:00Z"}"#,
        ] {
            assert_eq!(standing_of_entry("k", value), QuotaStanding::Unreadable);
        }
    }
}
