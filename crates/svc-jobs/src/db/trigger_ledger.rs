use async_trait::async_trait;
use bc_jobs::domain::ids::{JobId, RunId};
use bc_jobs::ports::PortError;
use bc_jobs::ports::transport::{TriggerSequence, TriggerWire};
use bc_jobs::ports::trigger_ledger::{AwaitedRun, TriggerLedger};
use sqlx::Row;
use sqlx::postgres::PgRow;
use uuid::Uuid;

use super::PgStore;
use super::hydrate::unavailable;

const RECORD: &str = "INSERT INTO run_triggers (run_id, stream_sequence, wire_version) \
     VALUES ($1, $2, $3) ON CONFLICT (run_id) DO NOTHING";

const WIRE_OF: &str = "SELECT wire_version FROM run_triggers WHERE run_id = $1";

const AWAITING: &str = "SELECT r.job_id::uuid AS job_id, r.id::uuid AS run_id \
     FROM run_triggers t JOIN runs r ON r.id = t.run_id \
     WHERE t.stream_sequence = $1 \
     ORDER BY r.dispatched_at DESC, r.id DESC LIMIT 1";

#[async_trait]
impl TriggerLedger for PgStore {
    async fn record_trigger_sequence(
        &self,
        run_id: RunId,
        sequence: TriggerSequence,
        wire: TriggerWire,
    ) -> Result<(), PortError> {
        sqlx::query(RECORD)
            .bind(run_id.as_uuid())
            .bind(stored(sequence)?)
            .bind(wire.version())
            .execute(self.pool())
            .await
            .map_err(unavailable)?;
        Ok(())
    }

    async fn trigger_wire_of(&self, run_id: RunId) -> Result<Option<TriggerWire>, PortError> {
        let version: Option<i16> = sqlx::query_scalar(WIRE_OF)
            .bind(run_id.as_uuid())
            .fetch_optional(self.pool())
            .await
            .map_err(unavailable)?;
        version
            .map(|version| {
                TriggerWire::of_version(version).ok_or_else(|| PortError::Unavailable {
                    detail: format!("the ledger holds an unknown trigger version {version}"),
                })
            })
            .transpose()
    }

    async fn run_of_trigger_sequence(
        &self,
        sequence: TriggerSequence,
    ) -> Result<Option<AwaitedRun>, PortError> {
        let row = sqlx::query(AWAITING)
            .bind(stored(sequence)?)
            .fetch_optional(self.pool())
            .await
            .map_err(unavailable)?;
        row.map(|row| awaited(&row)).transpose()
    }
}

fn stored(sequence: TriggerSequence) -> Result<i64, PortError> {
    i64::try_from(sequence.get()).map_err(|error| PortError::Unavailable {
        detail: format!(
            "the stream sequence {} does not fit the ledger: {error}",
            sequence.get()
        ),
    })
}

fn awaited(row: &PgRow) -> Result<AwaitedRun, PortError> {
    let job: Uuid = row.get("job_id");
    let run: Uuid = row.get("run_id");
    Ok(AwaitedRun {
        job_id: JobId::new(job)?,
        run_id: RunId::new(run)?,
    })
}
