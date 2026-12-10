use std::collections::HashSet;

use async_trait::async_trait;

use crate::domain::attempts::AttemptNumber;
use crate::domain::config::RunnerConfig;
use crate::domain::context::JobContext;
use crate::domain::ids::{JobId, RunId};
use crate::domain::job::{Job, JobCall};
use crate::domain::keys::{InstanceKey, RunnerTypeKey};
use crate::domain::passport::JobPassport;
use crate::domain::payload::JobPayload;
use crate::domain::quota::StopCause;
use crate::domain::references::KnownUser;
use crate::error::JobsError;
use crate::ports::PortError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunTrigger {
    pub job_id: JobId,
    pub run_id: RunId,
    pub runner_type: RunnerTypeKey,
    pub config: Option<RunnerConfig>,
    pub attempt: AttemptNumber,
    pub triggered_by: Option<KnownUser>,
    pub parent_job_id: JobId,
    pub initial_job_id: JobId,
    pub passport: JobPassport,
    pub context: JobContext,
    pub payload: Option<JobPayload>,
    pub call: Option<JobCall>,
    pub restart_of_run_id: Option<RunId>,
}

impl RunTrigger {
    pub fn of_job(job: &Job, run_id: RunId, attempt: AttemptNumber) -> Result<Self, JobsError> {
        let passport = job.passport().cloned().ok_or(JobsError::PassportRequired)?;
        Ok(Self {
            job_id: job.id(),
            run_id,
            runner_type: job.runner_type().clone(),
            config: job.config().cloned(),
            attempt,
            triggered_by: job.triggered_by().cloned(),
            parent_job_id: job.wire_parent_job_id(),
            initial_job_id: job.initial_job_id(),
            passport,
            context: job.context().clone(),
            payload: job.payload().cloned(),
            call: job.call().copied(),
            restart_of_run_id: job.restart_of_run_id(),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AnnouncedInstance {
    pub runner_type: RunnerTypeKey,
    pub instance_key: InstanceKey,
}

/// The wire version a trigger is published in. Version 3 carries the context;
/// version 2 does not. A runner type gets version 2 until Jobs sees, on the
/// trigger stream, a consumer of its version 3 triggers, and version 3 from
/// then on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TriggerWire {
    V2,
    V3,
}

impl TriggerWire {
    pub fn version(self) -> i16 {
        match self {
            Self::V2 => 2,
            Self::V3 => 3,
        }
    }

    pub fn of_version(version: i16) -> Option<Self> {
        match version {
            2 => Some(Self::V2),
            3 => Some(Self::V3),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TriggerSequence(u64);

impl TriggerSequence {
    pub fn new(value: u64) -> Option<Self> {
        (value > 0).then_some(Self(value))
    }

    pub fn get(self) -> u64 {
        self.0
    }
}

#[async_trait]
pub trait RunnerTransport: Send + Sync {
    async fn dispatch(
        &self,
        trigger: &RunTrigger,
        wire: TriggerWire,
    ) -> Result<TriggerSequence, PortError>;

    async fn request_stop(&self, run_id: RunId, cause: Option<StopCause>) -> Result<(), PortError>;

    async fn withdraw_stop(&self, run_id: RunId) -> Result<(), PortError>;

    async fn withdraw_trigger(
        &self,
        run_id: RunId,
        runner_type: &RunnerTypeKey,
        wire: TriggerWire,
    ) -> Result<(), PortError>;

    /// The keys of the runner types a consumer on the trigger stream reads the
    /// version 3 triggers of.
    async fn runner_types_reading_v3_triggers(&self) -> Result<HashSet<String>, PortError>;

    async fn announced_instances(&self) -> Result<HashSet<AnnouncedInstance>, PortError>;

    async fn announces(&self, instance: &AnnouncedInstance) -> Result<bool, PortError>;

    async fn acknowledged_start(
        &self,
        run_id: RunId,
        runner_type: &RunnerTypeKey,
    ) -> Result<Option<InstanceKey>, PortError>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fixtures::{JobBuilder, run_id};

    #[test]
    fn a_stream_sequence_starts_at_one() {
        assert_eq!(TriggerSequence::new(0), None);
        assert_eq!(TriggerSequence::new(7).map(TriggerSequence::get), Some(7));
    }

    #[test]
    fn a_trigger_is_built_only_for_a_job_that_holds_a_passport() {
        let attempt = AttemptNumber::new(1).unwrap();
        let with = JobBuilder::new().build();
        assert!(RunTrigger::of_job(&with, run_id(), attempt).is_ok());
        let without = JobBuilder::new().without_passport().build();
        assert_eq!(
            RunTrigger::of_job(&without, run_id(), attempt),
            Err(JobsError::PassportRequired)
        );
    }
}
