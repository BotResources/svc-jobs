use super::refusal::RunnerRefusal;
use crate::domain::payload::{JobPayload, PayloadAttachment};
use crate::domain::requester::Requester;
use crate::error::JobsError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeptPayload {
    pub message: String,
    pub attachments: Vec<PayloadAttachment>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredPayload {
    pub uploader: Requester,
    pub payload: KeptPayload,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExistingJob {
    pub requester: Requester,
    pub payload: Option<JobPayload>,
    pub request_data_erased: bool,
}

impl ExistingJob {
    fn holds_a_kept_payload(&self) -> bool {
        self.payload.as_ref().is_some_and(JobPayload::is_kept)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadRefusal {
    JobExistsNotYours,
    PayloadAlreadyUploaded,
    RequestDataErased,
}

impl UploadRefusal {
    pub fn code(&self) -> &'static str {
        match self {
            Self::JobExistsNotYours => "job_exists_not_yours",
            Self::PayloadAlreadyUploaded => "payload_already_uploaded",
            Self::RequestDataErased => "request_data_erased",
        }
    }

    pub fn message(&self) -> &'static str {
        match self {
            Self::JobExistsNotYours => {
                "The Job exists and its Requester is not the one that uploads."
            }
            Self::PayloadAlreadyUploaded => {
                "The Job id already has a payload, and the payload of a Job never changes."
            }
            Self::RequestDataErased => "Jobs erased the request data of the Job.",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UploadAdmission {
    Store,
    Absorbed,
}

pub fn decide_upload(
    uploader: &Requester,
    incoming: &KeptPayload,
    job: Option<&ExistingJob>,
    stored: Option<&StoredPayload>,
) -> Result<UploadAdmission, UploadRefusal> {
    if let Some(job) = job {
        if !job.requester.is_the_same_party_as(uploader) {
            return Err(UploadRefusal::JobExistsNotYours);
        }
        if job.request_data_erased {
            return Err(UploadRefusal::RequestDataErased);
        }
        if !job.holds_a_kept_payload() {
            return Err(UploadRefusal::PayloadAlreadyUploaded);
        }
    }
    match stored {
        None => Ok(UploadAdmission::Store),
        Some(known)
            if known.uploader.is_the_same_party_as(uploader) && &known.payload == incoming =>
        {
            Ok(UploadAdmission::Absorbed)
        }
        Some(_) => Err(UploadRefusal::PayloadAlreadyUploaded),
    }
}

pub fn guard_job_serves_kept_payload(payload: Option<&JobPayload>) -> Result<(), RunnerRefusal> {
    match payload {
        Some(payload) if payload.is_kept() => Ok(()),
        _ => Err(RunnerRefusal::NoKeptPayload),
    }
}

pub fn guard_kept_payload_uploaded(
    creator: &Requester,
    stored: Option<&StoredPayload>,
) -> Result<(), JobsError> {
    match stored {
        None => Err(JobsError::PayloadNotUploaded),
        Some(known) if known.uploader.is_the_same_party_as(creator) => Ok(()),
        Some(_) => Err(JobsError::PayloadUploaderMismatch),
    }
}

#[cfg(test)]
mod tests;
