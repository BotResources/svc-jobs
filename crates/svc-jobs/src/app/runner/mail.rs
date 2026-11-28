use bc_jobs::domain::ids::{AgentId, AttachmentId, JobId, MailId};
use bc_jobs::domain::mail::attachment::AttachmentBody;
use bc_jobs::domain::mail::author::{MailAuthor, SourceConversation};
use bc_jobs::domain::mail::content::{AttachmentRef, MailContent};
use bc_jobs::domain::mail::views::MailRead;
use bc_jobs::domain::quota::RefusedPlaces;
use bc_jobs::domain::runner::refusal::RunnerRefusal;
use bc_jobs::ports::mail::{
    AttachmentStore, MailReader, MailSender, Minting, RefusedMail, SendMail, Sent, UploadAttachment,
};
use uuid::Uuid;

use super::{Jobs, Outcome, WorkIds, started};
use crate::app::{quota, service_metadata};
use crate::error::ServiceError;

pub struct SendMailInput {
    pub work: WorkIds,
    pub mail_id: Uuid,
    pub from: Uuid,
    pub author: String,
    pub source_conversation_id: Uuid,
    pub subject: String,
    pub body: String,
    pub to: Vec<Uuid>,
    pub cc: Vec<Uuid>,
    pub attachments: Vec<(Uuid, String)>,
}

pub async fn send_mail(jobs: &Jobs, input: SendMailInput) -> Outcome<Sent> {
    started(jobs, &input.work).await?;
    let (work, mail_id, from) = (
        input.work.clone(),
        MailId::new(input.mail_id),
        AgentId::new(input.from),
    );
    let outcome = deliver(jobs, input).await?;
    match &outcome {
        Ok(sent) if sent.wakes_restart => jobs.start_due_restarts().await,
        Err(RunnerRefusal::Mail(refusal)) if refusal.leaves_a_mail_notice() => {
            let metadata = service_metadata();
            jobs.store
                .note_refused_mail(
                    RefusedMail {
                        work: work.named(),
                        from,
                        mail_id,
                        refusal,
                    },
                    Minting {
                        ids: jobs.ids.as_ref(),
                        metadata: &metadata,
                        at: jobs.clock.now(),
                    },
                )
                .await?;
        }
        _ => {}
    }
    Ok(outcome)
}

async fn deliver(jobs: &Jobs, input: SendMailInput) -> Outcome<Sent> {
    let author = match MailAuthor::new(input.author) {
        Ok(author) => author,
        Err(refusal) => return Ok(Err(refusal.into())),
    };
    let source_conversation = match SourceConversation::new(input.source_conversation_id) {
        Ok(source) => source,
        Err(refusal) => return Ok(Err(refusal.into())),
    };
    let content = MailContent {
        mail_id: MailId::new(input.mail_id),
        from: AgentId::new(input.from),
        author,
        source_conversation,
        subject: input.subject,
        body: input.body,
        to: input.to.into_iter().map(AgentId::new).collect(),
        cc: input.cc.into_iter().map(AgentId::new).collect(),
        attachments: input
            .attachments
            .into_iter()
            .map(|(attachment_id, name)| AttachmentRef {
                attachment_id: AttachmentId::new(attachment_id),
                name,
            })
            .collect(),
    }
    .canonical();
    let quota = sender_quota(jobs, input.work.job_id).await?;
    let metadata = service_metadata();
    let sent = jobs
        .store
        .send_mail(
            SendMail {
                work: input.work.named(),
                content,
                quota,
            },
            Minting {
                ids: jobs.ids.as_ref(),
                metadata: &metadata,
                at: jobs.clock.now(),
            },
        )
        .await?;
    Ok(sent)
}

/// Where quota refuses a restart that this mail would wake: every agent of a
/// Tree works for the user of its Initial Job, the sender's user. A sender
/// whose Job Jobs does not know is refused by the send itself.
async fn sender_quota(jobs: &Jobs, job_id: Uuid) -> Result<RefusedPlaces, ServiceError> {
    if !jobs.quota.enforcement.is_enabled() {
        return Ok(RefusedPlaces::NONE);
    }
    let Ok(job_id) = JobId::new(job_id) else {
        return Ok(RefusedPlaces::NONE);
    };
    match jobs.load(job_id).await? {
        Some(job) => quota::refused_places(jobs, job.triggered_by()).await,
        None => Ok(RefusedPlaces::NONE),
    }
}

pub struct AttachmentInput {
    pub work: WorkIds,
    pub mail_id: Uuid,
    pub attachment_id: Uuid,
    pub from: Uuid,
    pub name: String,
    pub content_type: String,
    pub content: String,
}

pub async fn upload_attachment(jobs: &Jobs, input: AttachmentInput) -> Outcome<()> {
    started(jobs, &input.work).await?;
    Ok(jobs
        .store
        .upload_attachment(
            UploadAttachment {
                work: input.work.named(),
                mail_id: MailId::new(input.mail_id),
                attachment_id: AttachmentId::new(input.attachment_id),
                from: AgentId::new(input.from),
                name: input.name,
                content_type: input.content_type,
                content: input.content,
            },
            jobs.clock.now(),
        )
        .await?)
}

pub async fn read_mail(
    jobs: &Jobs,
    work: &WorkIds,
    mail_id: Uuid,
    address: Uuid,
) -> Outcome<MailRead> {
    started(jobs, work).await?;
    Ok(jobs
        .store
        .read_mail(work.named(), MailId::new(mail_id), AgentId::new(address))
        .await?)
}

pub async fn fetch_attachment(
    jobs: &Jobs,
    work: &WorkIds,
    mail_id: Uuid,
    attachment_id: Uuid,
) -> Outcome<AttachmentBody> {
    started(jobs, work).await?;
    Ok(jobs
        .store
        .fetch_attachment(
            work.named(),
            MailId::new(mail_id),
            AttachmentId::new(attachment_id),
        )
        .await?)
}
