use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Semaphore;

use bc_jobs::JobsError;
use contract_jobs::runner as wire;
use futures::StreamExt;

use super::RunnerChannels;
use super::trigger::wire_trigger_v3;
use crate::app::Jobs;
use crate::app::claim::{self, ClaimAnswer, ClaimRequest};
use crate::error::ServiceError;
use crate::supervision::Established;

pub const CLAIM_QUEUE_GROUP: &str = "svc_jobs_claims";
pub const BUSY_RETRY_AFTER_MS: u64 = 1_000;

const CLAIM_V2_PREFIX: &str = "jobs.claim.v2.";
const CLAIM_V3_PREFIX: &str = "jobs.claim.v3.";

/// The two versions of the claim Jobs answers side by side: a claim of
/// version 2 gets work of version 2, a claim of version 3 work of version 3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimWire {
    V2,
    V3,
}

impl ClaimWire {
    fn of_subject(subject: &str) -> Option<(Self, &str)> {
        if let Some(runner_type) = subject.strip_prefix(CLAIM_V3_PREFIX) {
            return Some((Self::V3, runner_type));
        }
        subject
            .strip_prefix(CLAIM_V2_PREFIX)
            .map(|runner_type| (Self::V2, runner_type))
    }
}

/// A claim reply before it is written in the version of its claim.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Reply {
    Served(Box<wire::TriggerV3>),
    Empty,
    Refused(wire::ClaimRefusal),
    Busy,
}

impl Reply {
    fn v2(self) -> wire::ClaimReplyV2 {
        match self {
            Self::Served(run) => wire::ClaimReplyV2::served(run.without_context()),
            Self::Empty => wire::ClaimReplyV2::empty(),
            Self::Refused(reason) => wire::ClaimReplyV2::refused(reason),
            Self::Busy => wire::ClaimReplyV2::busy(BUSY_RETRY_AFTER_MS),
        }
    }

    fn v3(self) -> wire::ClaimReplyV3 {
        match self {
            Self::Served(run) => wire::ClaimReplyV3::served(*run),
            Self::Empty => wire::ClaimReplyV3::empty(),
            Self::Refused(reason) => wire::ClaimReplyV3::refused(reason),
            Self::Busy => wire::ClaimReplyV3::busy(BUSY_RETRY_AFTER_MS),
        }
    }

    fn encode(self, version: ClaimWire) -> Result<Vec<u8>, serde_json::Error> {
        match version {
            ClaimWire::V2 => serde_json::to_vec(&self.v2()),
            ClaimWire::V3 => serde_json::to_vec(&self.v3()),
        }
    }
}

async fn subscribe(
    client: &async_nats::Client,
    filter: &str,
) -> Result<async_nats::Subscriber, ServiceError> {
    client
        .queue_subscribe(filter.to_owned(), CLAIM_QUEUE_GROUP.to_owned())
        .await
        .map_err(|error| ServiceError::Infra(error.to_string()))
}

pub async fn respond(
    channels: RunnerChannels,
    jobs: Arc<Jobs>,
    established: Established,
) -> Result<(), ServiceError> {
    let client = channels.client();
    let held = Arc::new(Semaphore::new(jobs.claims.max_held));
    let v2 = subscribe(&client, wire::CLAIM_V2_FILTER).await?;
    let v3 = subscribe(&client, wire::CLAIM_V3_FILTER).await?;
    let mut claims = futures::stream::select(v2, v3);
    established.signal();
    while let Some(message) = claims.next().await {
        let Some(reply_to) = message.reply.clone() else {
            tracing::debug!(subject = %message.subject, "a claim with no reply subject, ignored");
            continue;
        };
        let client = client.clone();
        let jobs = Arc::clone(&jobs);
        let permit = Arc::clone(&held).try_acquire_owned().ok();
        tokio::spawn(async move {
            let subject = message.subject.as_str();
            let version = ClaimWire::of_subject(subject).map_or(ClaimWire::V2, |(wire, _)| wire);
            let reply = match permit {
                Some(_permit) => answer(&jobs, subject, &message.payload).await,
                None => {
                    tracing::debug!("the pod holds as many claims as it may; answered busy");
                    Reply::Busy
                }
            };
            let bytes = match reply.encode(version) {
                Ok(bytes) => bytes,
                Err(error) => {
                    tracing::error!(error = %error, "a claim reply could not be encoded");
                    return;
                }
            };
            if let Err(error) = client.publish(reply_to, bytes.into()).await {
                tracing::warn!(
                    error = %error,
                    "a claim reply could not be sent; the instance claims again and a reserved \
                     run is handed back to the same claim"
                );
            }
        });
    }
    Err(ServiceError::Infra(
        "the claim subscription ended; the responder restarts and resubscribes".to_owned(),
    ))
}

/// The instance, claim id and wait of a claim, whichever its version.
fn read_claim(version: ClaimWire, payload: &[u8]) -> Result<(String, uuid::Uuid, u64), String> {
    match version {
        ClaimWire::V2 => {
            let claim: wire::ClaimV2 =
                serde_json::from_slice(payload).map_err(|error| error.to_string())?;
            (claim.version == wire::WIRE_VERSION_V2)
                .then_some((claim.instance_key, claim.claim_id, claim.wait_ms))
                .ok_or_else(|| {
                    format!(
                        "a claim of version {} on a version 2 subject",
                        claim.version
                    )
                })
        }
        ClaimWire::V3 => {
            let claim: wire::ClaimV3 =
                serde_json::from_slice(payload).map_err(|error| error.to_string())?;
            (claim.version == wire::WIRE_VERSION_V3)
                .then_some((claim.instance_key, claim.claim_id, claim.wait_ms))
                .ok_or_else(|| {
                    format!(
                        "a claim of version {} on a version 3 subject",
                        claim.version
                    )
                })
        }
    }
}

async fn answer(jobs: &Jobs, subject: &str, payload: &[u8]) -> Reply {
    let Some((version, runner_type)) = ClaimWire::of_subject(subject) else {
        return Reply::Refused(wire::ClaimRefusal::MalformedClaim);
    };
    let (instance_key, claim_id, wait_ms) = match read_claim(version, payload) {
        Ok(read) => read,
        Err(error) => {
            tracing::warn!(subject, error = %error, "a claim this service cannot read, refused");
            return Reply::Refused(wire::ClaimRefusal::MalformedClaim);
        }
    };
    let request = ClaimRequest {
        runner_type: runner_type.to_owned(),
        instance_key,
        claim_id,
        wait: Duration::from_millis(wait_ms),
    };
    reply_of(claim::serve(jobs, request).await)
}

fn reply_of(answer: ClaimAnswer) -> Reply {
    match answer {
        ClaimAnswer::Served(trigger) => Reply::Served(Box::new(wire_trigger_v3(&trigger))),
        ClaimAnswer::Empty => Reply::Empty,
        ClaimAnswer::Spent => Reply::Refused(wire::ClaimRefusal::ClaimSpent),
        ClaimAnswer::Malformed => Reply::Refused(wire::ClaimRefusal::MalformedClaim),
        ClaimAnswer::Unavailable => Reply::Busy,
        ClaimAnswer::Refused(refusal) => match refusal {
            JobsError::InstanceUnknown { .. } => {
                Reply::Refused(wire::ClaimRefusal::InstanceUnknown)
            }
            JobsError::NotClaimMode { .. } => Reply::Refused(wire::ClaimRefusal::NotClaimMode),
            JobsError::InstanceDraining { .. } => {
                Reply::Refused(wire::ClaimRefusal::InstanceDraining)
            }
            JobsError::RunnerTypeRetired { .. } => {
                Reply::Refused(wire::ClaimRefusal::RunnerTypeRetired)
            }
            unexpected => {
                tracing::warn!(
                    code = unexpected.code(),
                    "a claim met a refusal it has no published code for; answered busy"
                );
                Reply::Busy
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unexpected_refusal_or_a_failure_is_busy_never_instance_unknown() {
        let unexpected = reply_of(ClaimAnswer::Refused(JobsError::RetryNotScheduled)).v2();
        let failed = reply_of(ClaimAnswer::Unavailable).v2();
        for reply in [unexpected, failed] {
            assert_eq!(reply.reason, Some(wire::ClaimRefusal::Busy.into()));
            assert_eq!(reply.retry_after_ms, Some(BUSY_RETRY_AFTER_MS));
        }
    }

    #[test]
    fn every_domain_refusal_of_a_claim_keeps_its_published_code() {
        let draining = reply_of(ClaimAnswer::Refused(JobsError::InstanceDraining {
            instance_key: "pod-1".to_owned(),
        }))
        .v3();
        assert_eq!(
            draining.reason,
            Some(wire::ClaimRefusal::InstanceDraining.into())
        );
        assert_eq!(draining.retry_after_ms, None);
    }

    #[test]
    fn a_claim_subject_names_its_version_and_its_runner_type() {
        assert_eq!(
            ClaimWire::of_subject("jobs.claim.v2.analyst"),
            Some((ClaimWire::V2, "analyst"))
        );
        assert_eq!(
            ClaimWire::of_subject("jobs.claim.v3.analyst"),
            Some((ClaimWire::V3, "analyst"))
        );
        assert_eq!(ClaimWire::of_subject("jobs.claim.analyst"), None);
    }

    #[test]
    fn a_claim_of_the_other_version_on_a_subject_is_malformed() {
        let claim = serde_json::json!({
            "version": 2, "instance_key": "pod-1", "claim_id": uuid::Uuid::now_v7(), "wait_ms": 5
        });
        let bytes = serde_json::to_vec(&claim).unwrap();
        assert!(read_claim(ClaimWire::V2, &bytes).is_ok());
        assert!(read_claim(ClaimWire::V3, &bytes).is_err());
    }

    #[test]
    fn a_busy_reply_is_written_in_the_version_of_its_claim() {
        let v2: serde_json::Value =
            serde_json::from_slice(&Reply::Busy.encode(ClaimWire::V2).unwrap()).unwrap();
        let v3: serde_json::Value =
            serde_json::from_slice(&Reply::Busy.encode(ClaimWire::V3).unwrap()).unwrap();
        assert_eq!(v2["version"], 2);
        assert_eq!(v3["version"], 3);
    }
}
