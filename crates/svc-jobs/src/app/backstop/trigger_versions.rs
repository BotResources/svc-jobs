use crate::app::Jobs;
use crate::error::ServiceError;

/// Records the runner types a consumer on the trigger stream reads the version
/// 3 triggers of: Jobs publishes version 3 to them from then on. A listing
/// that fails changes nothing; the next sweep looks again.
pub(super) async fn observe(jobs: &Jobs) -> Result<(), ServiceError> {
    let readers = match jobs.transport.runner_types_reading_v3_triggers().await {
        Ok(readers) => readers,
        Err(error) => {
            tracing::warn!(
                error = %error,
                "the consumers of the trigger stream could not be listed; the runner types keep \
                 the trigger version they have until the next sweep"
            );
            return Ok(());
        }
    };
    let mut readers: Vec<String> = readers.into_iter().collect();
    readers.sort_unstable();
    let moved = jobs
        .store
        .observe_v3_trigger_readers(&readers, jobs.clock.now())
        .await?;
    for runner_type in moved {
        tracing::info!(
            runner_type,
            "a consumer reads the version 3 triggers of this runner type; Jobs publishes version 3 \
             to it from now on"
        );
    }
    Ok(())
}
