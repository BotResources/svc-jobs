//! The runner types Jobs publishes version 3 triggers to, and since when.

use bc_jobs::domain::keys::RunnerTypeKey;
use bc_jobs::ports::PortError;
use bc_jobs::ports::transport::TriggerWire;
use chrono::{DateTime, Utc};

use super::PgStore;
use super::hydrate::unavailable;

const OBSERVED_AT: &str = "SELECT observed_at FROM trigger_v3_runner_types WHERE type_key = $1";

const OBSERVE: &str = "INSERT INTO trigger_v3_runner_types (type_key, observed_at) \
     SELECT unnest($1::text[]), $2 ON CONFLICT (type_key) DO NOTHING RETURNING type_key";

impl PgStore {
    /// When Jobs first saw a consumer of the version 3 triggers of this type;
    /// none while it publishes version 2 to it.
    pub async fn trigger_v3_since(
        &self,
        runner_type: &RunnerTypeKey,
    ) -> Result<Option<DateTime<Utc>>, PortError> {
        sqlx::query_scalar(OBSERVED_AT)
            .bind(runner_type.as_str())
            .fetch_optional(self.pool())
            .await
            .map_err(unavailable)
    }

    pub async fn trigger_wire_for(
        &self,
        runner_type: &RunnerTypeKey,
    ) -> Result<TriggerWire, PortError> {
        Ok(match self.trigger_v3_since(runner_type).await? {
            Some(_) => TriggerWire::V3,
            None => TriggerWire::V2,
        })
    }

    /// Records the types a consumer of the version 3 triggers was seen for.
    /// A type keeps the moment it was first seen: returns the newly recorded.
    pub async fn observe_v3_trigger_readers(
        &self,
        types: &[String],
        at: DateTime<Utc>,
    ) -> Result<Vec<String>, PortError> {
        if types.is_empty() {
            return Ok(Vec::new());
        }
        sqlx::query_scalar(OBSERVE)
            .bind(types)
            .bind(at)
            .fetch_all(self.pool())
            .await
            .map_err(unavailable)
    }
}
