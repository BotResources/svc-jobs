use super::*;
use crate::domain::ownership::ActorRef;
use crate::fixtures::run_id;
use uuid::Uuid;

fn payload(message: &str) -> KeptPayload {
    KeptPayload {
        message: message.to_owned(),
        attachments: vec![],
    }
}

fn service() -> Requester {
    Requester::Service(Some(ActorRef::new(Uuid::now_v7())))
}

#[test]
fn a_first_upload_for_a_job_id_that_does_not_exist_is_stored() {
    assert_eq!(
        decide_upload(&service(), &payload("m"), None, None),
        Ok(UploadAdmission::Store)
    );
}

#[test]
fn an_identical_repeated_upload_by_the_same_uploader_is_absorbed() {
    let uploader = Requester::Run(run_id());
    let stored = StoredPayload {
        uploader,
        payload: payload("m"),
    };
    assert_eq!(
        decide_upload(&uploader, &payload("m"), None, Some(&stored)),
        Ok(UploadAdmission::Absorbed)
    );
}

#[test]
fn any_other_upload_for_a_job_id_that_has_a_payload_is_refused() {
    let uploader = Requester::Run(run_id());
    let stored = StoredPayload {
        uploader,
        payload: payload("m"),
    };
    assert_eq!(
        decide_upload(&uploader, &payload("other"), None, Some(&stored)),
        Err(UploadRefusal::PayloadAlreadyUploaded)
    );
    assert_eq!(
        decide_upload(
            &Requester::Run(run_id()),
            &payload("m"),
            None,
            Some(&stored)
        ),
        Err(UploadRefusal::PayloadAlreadyUploaded)
    );
}

#[test]
fn a_creation_naming_a_kept_payload_needs_it_uploaded_by_the_creator() {
    let creator = Requester::Run(run_id());
    let stored = StoredPayload {
        uploader: creator,
        payload: payload("m"),
    };
    assert_eq!(guard_kept_payload_uploaded(&creator, Some(&stored)), Ok(()));
    assert_eq!(
        guard_kept_payload_uploaded(&creator, None),
        Err(JobsError::PayloadNotUploaded)
    );
    assert_eq!(
        guard_kept_payload_uploaded(&Requester::Run(run_id()), Some(&stored)),
        Err(JobsError::PayloadUploaderMismatch)
    );
    assert_eq!(
        guard_kept_payload_uploaded(&service(), Some(&stored)),
        Err(JobsError::PayloadUploaderMismatch)
    );
}

#[test]
fn a_payload_a_service_uploaded_serves_the_creation_of_any_service_and_of_no_run() {
    let stored = StoredPayload {
        uploader: service(),
        payload: payload("m"),
    };
    for creator in [service(), Requester::Service(None)] {
        assert_eq!(guard_kept_payload_uploaded(&creator, Some(&stored)), Ok(()));
        assert_eq!(
            decide_upload(&creator, &payload("m"), None, Some(&stored)),
            Ok(UploadAdmission::Absorbed)
        );
    }
    assert_eq!(
        guard_kept_payload_uploaded(&Requester::Run(run_id()), Some(&stored)),
        Err(JobsError::PayloadUploaderMismatch)
    );
    assert_eq!(
        decide_upload(
            &Requester::Run(run_id()),
            &payload("m"),
            None,
            Some(&stored)
        ),
        Err(UploadRefusal::PayloadAlreadyUploaded)
    );
}

fn job_of(requester: Requester, payload: Option<JobPayload>) -> ExistingJob {
    ExistingJob {
        requester,
        payload,
        request_data_erased: false,
    }
}

fn inline() -> JobPayload {
    JobPayload::Inline {
        message: "m".to_owned(),
        attachments: vec![],
    }
}

fn reference() -> JobPayload {
    JobPayload::Reference {
        service: "docs".to_owned(),
        document_id: "d".to_owned(),
    }
}

#[test]
fn a_job_that_a_run_requested_takes_an_upload_only_from_that_run() {
    let requester = Requester::Run(run_id());
    let kept = job_of(requester, Some(JobPayload::Kept));
    assert_eq!(
        decide_upload(&requester, &payload("m"), Some(&kept), None),
        Ok(UploadAdmission::Store)
    );
    for stranger in [service(), Requester::Run(run_id())] {
        assert_eq!(
            decide_upload(&stranger, &payload("m"), Some(&kept), None),
            Err(UploadRefusal::JobExistsNotYours)
        );
    }
}

#[test]
fn a_job_that_a_service_requested_takes_an_upload_from_any_service_and_from_no_run() {
    for requester in [service(), Requester::Service(None)] {
        let kept = job_of(requester, Some(JobPayload::Kept));
        assert_eq!(
            decide_upload(&service(), &payload("m"), Some(&kept), None),
            Ok(UploadAdmission::Store)
        );
        assert_eq!(
            decide_upload(&Requester::Run(run_id()), &payload("m"), Some(&kept), None),
            Err(UploadRefusal::JobExistsNotYours)
        );
    }
}

#[test]
fn a_job_that_exists_without_a_kept_payload_takes_no_upload_from_its_requester() {
    let requester = Requester::Run(run_id());
    for form in [Some(inline()), Some(reference()), None] {
        let job = job_of(requester, form.clone());
        assert_eq!(
            decide_upload(&requester, &payload("m"), Some(&job), None),
            Err(UploadRefusal::PayloadAlreadyUploaded),
            "{form:?}"
        );
    }
}

#[test]
fn a_job_whose_request_data_was_erased_takes_no_upload_and_says_why() {
    let requester = Requester::Run(run_id());
    let erased = ExistingJob {
        requester,
        payload: None,
        request_data_erased: true,
    };
    assert_eq!(
        decide_upload(&requester, &payload("m"), Some(&erased), None),
        Err(UploadRefusal::RequestDataErased)
    );
    assert_eq!(
        decide_upload(&service(), &payload("m"), Some(&erased), None),
        Err(UploadRefusal::JobExistsNotYours),
        "the requester check still comes first"
    );
}

#[test]
fn the_requester_check_comes_before_the_payload_form_check() {
    let job = job_of(Requester::Run(run_id()), Some(inline()));
    assert_eq!(
        decide_upload(&service(), &payload("m"), Some(&job), None),
        Err(UploadRefusal::JobExistsNotYours)
    );
}

#[test]
fn only_a_job_of_the_kept_form_serves_a_kept_payload() {
    assert_eq!(
        guard_job_serves_kept_payload(Some(&JobPayload::Kept)),
        Ok(())
    );
    for form in [Some(inline()), Some(reference()), None] {
        assert_eq!(
            guard_job_serves_kept_payload(form.as_ref()),
            Err(RunnerRefusal::NoKeptPayload),
            "{form:?}"
        );
    }
}
