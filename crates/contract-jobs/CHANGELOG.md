# Changelog — contract-jobs

All notable changes to the published language of svc-jobs are documented
here. This crate is the inter-BC contract: a breaking change here ripples to
every consumer, so each version is deliberate. Release headings are plain
`## x.y.z` — the release pipeline greps that exact form before tagging.

## 0.10.0 - 2026-12-10

Implements the context offers of Jobs 0.11.0. No subject, constant, type or field of
contract-jobs 0.9.0 is removed or renamed.

- `integration.cmd.jobs.job.create.v4`: `CMD_JOB_CREATE_V4`,
  `cmd_job_create_v4_coords()`, `command_v4::CreateJobV4` (every field of
  `CreateJobV3` at the same level, plus an optional `context`) and
  `command_v4::CONTRACT_V4_SCHEMA_VERSION` (4).
- `context::Context` (a map of text to text) and the limits Jobs applies to a
  merged context: `CONTEXT_KEY_MAX_LEN`, `CONTEXT_VALUE_MAX_CHARS`,
  `CONTEXT_MAX_KEYS`, `CONTEXT_MAX_BYTES`. The library does not check them.
- `jobs.trigger.v3.{runner_type}`: `CMD_JOBS_TRIGGER_V3_RUNNER_TYPE`,
  `runner_transport::trigger_v3_subject`, `runner::TriggerV3` (the fields of
  `TriggerV2` plus `context`, always written, a missing one read as empty) and
  `TriggerV3::without_context()`. `TRIGGER_FILTER` already covers it.
- `jobs.claim.v3.{runner_type}`: `CMD_JOBS_CLAIM_V3_RUNNER_TYPE`,
  `runner_transport::claim_v3_subject`, `runner::CLAIM_V3_FILTER`,
  `runner::WIRE_VERSION_V3` (3), `runner::ClaimV3` (a missing `version` reads as
  3) and `runner::ClaimReplyV3` with `served`, `empty`, `refused` and `busy`.
- The creation refusals `REASON_CONTEXT_CONFLICT`, `REASON_INVALID_CONTEXT` and
  `REASON_CONTEXT_TOO_LARGE`.

## 0.9.0 - 2026-11-28

Implements the quota offers of Jobs 0.10.0. No subject, constant, type or field of
contract-jobs 0.8.0 is removed or renamed.

- `{user_id}` in the bucket `JOBS_QUOTA_BLOCKED`: `KV_USER_ID`,
  `quota::QUOTA_BLOCKED_BUCKET`, `quota::quota_blocked_key(user_id)` (the user id,
  lowercase and hyphenated), `quota::quota_blocked_user(key)` (the user of a key in
  that form only) and the value `quota::QuotaBlock { version, blocked_until }`. A
  missing `version` reads as 1. The quota service of a deployment writes the bucket;
  Jobs reads and watches it.
- `jobs.quota_enforcement` in `PUBLISHED_LANGUAGE`: `KV_JOBS_QUOTA_ENFORCEMENT`,
  `quota::QUOTA_ENFORCEMENT_KEY` and the value
  `quota::QuotaEnforcement { version, enabled, mode }`, with the closed
  `quota::QuotaEnforcementMode` (`StopNewTopJobs`, `StopNewJobs`, `StopAndCancel`;
  `STOP_NEW_TOP_JOBS`, `STOP_NEW_JOBS`, `STOP_AND_CANCEL`, also as the
  `quota::QUOTA_MODE_*` constants), `as_str()` and `from_code()`.
- `{run_id}` in `JOBS_CANCEL`: `runner::CancelRun` gains the optional
  `cause: Option<Reason<runner::CancelCause>>`, written only by a quota cancel, as
  `QUOTA_EXHAUSTED` (`runner::CancelCause::QuotaExhausted`,
  `runner::CANCEL_CAUSE_QUOTA_EXHAUSTED`). Every other entry carries no `cause` and
  is written as before; an entry of version 1 without the field still reads, and a
  cause outside the set keeps the entry readable as an unknown word.
- `event_v2::REASON_QUOTA_EXHAUSTED` (`quota_exhausted`): the reason code of a
  `creation_rejected` (version 2 payload unchanged) and of a refused manual retry.
- `quota::QUOTA_WIRE_VERSION` (`1`): the payload schema version of the blocked
  user entry and of the quota enforcement entry, their own constant; a missing
  `version` reads as it.
- `runner::CancelRun::new(run_id)` and `runner::CancelRun::with_cause(run_id,
  cause)`: the cancel entry of version 1, without and with a cause.
- Breaking for struct literals of `runner::CancelRun`: they need the `cause` field
  (or use the constructors).
- `event::REASON_DUPLICATE_ACTIVE_ENTITY` is documented as no longer emitted:
  since svc-jobs 0.8.0 a source reference may carry any number of live Jobs.
  The constant and its value are unchanged, so no consumer has to change.

## 0.8.0 - 2026-11-02

Implements the offers of Jobs 0.7.0 (50 offers). No subject, constant, type or field
of contract-jobs 0.7.0 is removed or renamed, and the obsolete offers keep their constants
and types: `event_v2::ItemKind` and `event_v2::RunItemArrived` are unchanged, still the
three words `MAIL`, `CC_NOTICE` and `NOTICE`.

- `integration.evt.jobs.run.item_arrived.v2`: `EVT_RUN_ITEM_ARRIVED_V2`,
  `event_v2::RunItemArrivedV2` (same fields as `RunItemArrived`, with the four-word
  `ItemKindV2`; the run, the item id and the item kind are required) and, with the
  `integration` feature, `evt_run_item_arrived_v2_coords()` (aggregate `run`). The
  integration builders are now twelve commands and twenty events.
- `event_v2::ItemKindV2` is new: the closed set of the four kinds of the doorbell of
  version 2 (`Mail`, `CcNotice`, `Notice`, `MailNotice`; `MAIL`, `CC_NOTICE`, `NOTICE`,
  `MAIL_NOTICE`). `event_v2::ItemKind` keeps its three words, and `RunItemArrived`
  (version 1) keeps reading and writing only these three: `MAIL_NOTICE` does not
  deserialize on version 1.
- `jobs.runner.started.{runner_type}`: `CMD_JOBS_RUNNER_STARTED_RUNNER_TYPE`,
  `runner_surface::started_subject`, `STARTED_FILTER`, `STARTED_PREFIX` and
  `runner_surface::StartedRequest { version, run_id, instance_key, start_id }`. A missing
  `version` reads as 1; the instance key is plain text; the start id is not checked. The
  reply is `SurfaceReply`.
- `runner_surface::SurfaceReason` gains `InstanceUnknown`, `RunHeld`,
  `RunReservedElsewhere` and `RunNotPending` (`instance_unknown`, `run_held`,
  `run_reserved_elsewhere`, `run_not_pending`): thirteen codes, shared by `SurfaceReply`
  and `ListAgentsReply`. A reason outside the set still deserializes as an unknown word.
- Breaking for exhaustive matches on `SurfaceReason`: a `match` on it needs arms for the
  new values (`InstanceUnknown`, `RunHeld`, `RunReservedElsewhere`, `RunNotPending`).
  Consumers of `ItemKind` and `RunItemArrived` need no change.

## 0.7.0 - 2026-10-30

- `graphql_roots`: the eleven GraphQL roots of the runner surface as public constants
  (`UPLOAD_PAYLOAD_ROOT`, `PAYLOAD_ROOT`, `UPLOAD_RESULT_ROOT`, `READ_RESULT_ROOT`,
  `UPLOAD_ATTACHMENT_ROOT`, `ATTACHMENT_ROOT`, `SEND_MAIL_ROOT`, `UNREAD_ROOT`,
  `MAIL_ROOT`, `SAVE_STATE_ROOT`, `SAVED_STATE_ROOT`) and `RUNNER_ROOTS`.
- `command_v3`: `CreateJobV3`, `FinishJobV3`, `FailJobV3`, `CancelJobV3`,
  `Payload`, `CallMode` and the `cmd_job_{create,cancel,fail,finish}_v3_coords()`.
- `event_v2`: `JobQueuedV2`, `JobCreationRejectedV2`, `JobStartedV2`,
  `JobPlanDeclaredV2`, `JobStepStartedV2`, `JobCompletedV2`, `JobFailedV2`,
  `JobCancelledV2`, `JobCancelAccepted`, `JobCommandRejected`, `RunItemArrived`
  and the matching `evt_*_coords()`.
- `runner::TriggerV2`, `runner::ClaimReplyV2`, `runner_transport::trigger_v2_subject`
  and `claim_v2_subject`.
- `runner_surface`: the requests `jobs.runner.register_agents.{runner_type}`,
  `jobs.runner.mark_read.{runner_type}` and `jobs.runner.list_agents.{runner_type}`
  — `RegisterAgents`, `MarkRead`, `ListAgents`, their replies and the closed
  `SurfaceReason` enum (`run_unknown`, `run_not_started`, `run_ended`,
  `run_removed`, `instance_mismatch`, `agent_id_in_other_tree`,
  `agent_id_not_finished`, `item_not_yours`, `malformed`: nine codes). Jobs sends no
  reply when it fails on its own side, so no `unavailable` reason exists: a request
  left unanswered is repeated.
- `runner::ClaimV2`: the claim of version 2; a missing `version` reads as 2.
  `Claim` (version 1) is unchanged.
- `TriggerV2.passport` is required: a version 2 trigger, or a version 2 claim reply
  serving a run, without it does not deserialize.
- `reason::Reason<T>`: the `reason` of `ClaimReplyV2`, `SurfaceReply` and
  `ListAgentsReply` is a known word or an unknown word that keeps its text and is
  never read as another reason. `ClaimReply` (version 1) is unchanged.
- No rustdoc or comment remains in the crate.

## 0.6.0 - 2026-10-26

Additive: every 0.5 subject, payload and constant is unchanged.

- `integration.cmd.jobs.job.create.v2`: `CMD_JOB_CREATE_V2`,
  `cmd_job_create_v2_coords()`, and the payload `command::CreateJobV2` — the
  v1 fields plus an optional `priority` (an integer, 1–5, 3 when absent,
  ignored for a child job; out of range is rejected as `invalid_priority`).
  `command::CreateJob` (v1) is untouched and requests 3.
- Claims for `CLAIM` runner types: `CMD_JOBS_CLAIM_RUNNER_TYPE`
  (`jobs.claim.{runner_type}`), `runner_transport::claim_subject`,
  `runner::CLAIM_FILTER`, `runner::Claim { version, instance_key, claim_id,
  wait_ms }` and `runner::ClaimReply { version, run, reason }` with
  `served` / `empty` / `refused`. A served `run` is exactly a `Trigger`.
- The closed refusal set `runner::ClaimRefusal` (`ALL`, `as_str`), each
  variant documenting the runner's reaction: `instance_unknown`,
  `not_claim_mode`, `instance_draining`, `runner_type_retired`,
  `claim_spent`, `malformed_claim` (a nil `claim_id` is malformed) and `busy`
  (wait `ClaimReply::retry_after_ms`, then repeat the same claim under the
  same `claim_id`), with the matching `CLAIM_REASON_*` constants and
  `ClaimReply::busy`.
- The run failure `RUN_FAILURE_CLAIM_LOST` (`claim_lost`) and the run
  cancellation reason `RUN_CANCELLATION_TRIGGER_STRANDED`
  (`trigger_stranded`, not counted as an attempt).
- The KV offer `jobs.dispatch_mode.{runner_type}`: `KV_JOBS_DISPATCH_MODE`,
  the module `dispatch_mode` with `DISPATCH_MODE_PREFIX`,
  `dispatch_mode_key`, `DispatchMode` (`PUSH` | `CLAIM`) and the value
  `RunnerTypeDispatchMode { version, runner_type, dispatch_mode }`. The
  `jobs.runner_type.` offer is unchanged.
- `jobs.trigger.{runner_type}` carries a deprecation intent: it serves `PUSH`
  types only, and goes once every type claims. No deletion version is set.

## 0.5.1 - 2026-10-17

- Dependency re-pin only. The contract is unchanged: subjects, KV prefixes,
  payload shapes and the runner-transport wire are byte-identical.
- The `integration` feature now returns `CommandCoords` / `EventCoords` /
  `CoordError` of `br-core-integration/v0.1.0` (and `br-util-nats-fabric` at
  `br-util-nats-fabric/v0.1.0`), pinned at the per-crate tags instead of the
  legacy workspace tag `v1.3.0`. A platform consumer on `br-service-engine`
  0.4.2 pins `contract-jobs/v0.5.1` together with the per-crate tags and
  resolves one copy of each type.
- Consumers still on the `v1.3.0` pin keep `contract-jobs/v0.5.0`. The default
  runner footprint pulls no BotResources library and is byte-identical.

## 0.5.0 - 2026-09-08

- Rebuilt on `br-rust-common` v1.3.0 (from v1.2.0). No change to the published
  subjects, KV prefixes, payload shapes or the runner-transport wire — a
  conforming producer or consumer is unaffected.
- Minor rather than patch because the `integration` feature's public API
  returns `br_core_integration` coordinate types (`CommandCoords`,
  `EventCoords`, `CoordError`): the `br-rust-common` these resolve against is
  part of this crate's contract, so a platform consumer enabling `integration`
  must agree on `br-rust-common` v1.3.0. The default runner footprint pulls no
  BotResources library and is byte-identical.

## 0.4.0 - 2026-09-01

- `runner::FailureReport::kind` is now the closed `runner::FailureKind`
  (`TRANSIENT` | `PERMANENT`) instead of `Option<String>`. The offer always
  declared a two-word retry vocabulary; typing it as free text left the
  enforcement to the receiver's runtime, where the only available answer is to
  discard a terminal fact — which is exactly what happened in dev on
  2026-08-25, a runner publishing `"kind": "scaffold"` and its job stalling.
  The constraint now lives in the producer's compiler.
- Source-breaking for producers by design, wire-identical for conforming ones:
  the field keeps its name, its uppercase codes and its absence. An absent kind
  still parses and still means `PERMANENT` (`FailureKind::default()`), and a
  report that declares no kind still writes no `kind` field.
- Runner-side adoption: recompile against this version. A runner that sent a
  word outside the vocabulary now fails to build instead of shipping.
- Added `RunnerStatusFact::as_str` / `parse` and `RunnerStatusFact::ALL`
  (additive). The fact segment of a status subject is now readable from the
  crate that renders it, so a receiver dispatches on the same vocabulary it
  publishes instead of re-spelling the five words in its own consumer.

## 0.3.0 - 2026-08-27

- Added version 2 coordinates and subject constants for `job.cancel`,
  `job.finish`, and `job.fail`.
- Kept the command payload DTOs wire-identical across versions: the version 2
  change concerns admission semantics, not message shape. Version 1 constants
  and coordinates remain available to compatibility consumers.

## 0.2.0 - 2026-08-21

- Added the `jobs.runner_type.{runner_type}` Published Language key builder and
  the `catalog::RunnerType` DTO, versioned like every other wire value: a
  `version` field (wire v1) that defaults to 1 when absent. Entries carry
  `ACTIVE` or `DEPRECATED`; retirement is represented by retracting the key.

## 0.1.0 - 2026-08-17

- The offered subjects and KV key templates as constants, plus typed
  `CommandCoords`/`EventCoords` constructors for every integration subject.
- Two audiences, one crate: by default it carries the runner wire and the
  subject constants alone and depends on no BotResources library, so a runner
  binary never compiles `br-rust-common`; a platform service that publishes or
  consumes the integration subjects enables the `integration` feature, which
  adds the typed `CommandCoords`/`EventCoords` constructors.
- Payload types for the whole wire, transcribed from the sealed offers of 0.1:
  the four integration commands (`CreateJob`, `CancelJob`, `FinishJob`,
  `FailJob`), the eight integration events (`JobQueued`,
  `JobCreationRejected`, `JobStarted`, `JobPlanDeclared`, `JobStepStarted`,
  `JobCompleted`, `JobFailed`, `JobCancelled`) and the runner transport
  (`Trigger`, `RunStarted`, `PlanDeclared`, `StepStarted`, `RunCompleted`,
  `RunFailed`, `LogLine`, `CancelRun`, `Presence`) with the declared stream and
  bucket names.
- `Presence.status` is the closed enum `RunnerStatus` (`READY` | `DRAINING`),
  per the registry offer: `READY` takes new deliveries, `DRAINING` is alive and
  finishing its current runs while taking none. Any other code fails to parse,
  so a presence entry can never be read as `READY` by default.
- `Presence.capacity` is required and at least 1 (`Capacity`): a missing, zero
  or negative capacity fails to parse, so a presence entry is never read with a
  defaulted room.
- `CreateJob.producer` is required, as the offer requires it: every job names
  the producing bounded context the domain, the database and the administrator
  surface all need. A creation that omits it does not deserialize at all, so it
  takes the malformed-payload path — answered by a `creation_rejected` event
  naming the job id — instead of being attributed by guesswork. There is no
  fallback attribution and no reserved producer key: a job declared by a runner
  for its own child names its producer like any other producer does. When
  `source_bc` is present it must be that same key, or the creation is refused.
- Three shapes are supersets of the sealed offer text, each accepting a message
  that follows the offer literally: `CreateJob.triggered_by` accepts the offer's
  bare user id and also the pair `{ id, display_name }`, so a producer that
  already holds the name spares the administrator surface a lookup jobs cannot
  make; `LogLine.id` and `PlanDeclared.declaration_id` are optional so an
  at-least-once redelivery can be absorbed under the identity the runner already
  gave it, and a declaration identity outside the platform's UUIDv7 rule is
  recorded under a minted one rather than dropped.
- `RunFailed`'s retry hint is carried by the field `retry_after_seconds`, with
  the serde alias `retry_after` — the offer's name. Both spellings are accepted
  on the wire; the crate serialises the explicit one.
- The envelope's `command_id` constrains nothing beyond the envelope: the
  resolution a `job.cancel`, `job.finish` or `job.fail` opens is identified by
  an id svc-jobs mints, so a producer minting its command ids under any UUID
  version is served.
