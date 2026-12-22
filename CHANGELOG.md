# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).
Release headings are plain `## x.y.z` — the release pipeline greps that exact
form to decide whether a version ships.

## 0.12.0 - 2026-12-22

Version 0.12.0 of Jobs: the service that creates a Job decides who may finish,
fail or cancel it, before it sends the command. Jobs holds no rule about it:
the actor of a command, a person or a service account, is kept as attribution
and is never compared. Built on contract-jobs 0.10.0 and bc-jobs 0.15.0. No
change to the GraphQL SDL, the published contract or the schema; no migration.
Stored Jobs are read as before.

**Trust.** On a Job that a service requested, Jobs trusts any sender admitted on
the bus that names no Run, as version 2 of the finish, fail and cancel commands
already did. The publish permissions of the NATS fabric are the only barrier: a
deployment that must restrict who resolves a Job does it there or in the calling
service.

### Changed

- On a Job that a service requested (a creation without an acting Run), a
  finish, a fail or a cancel that names no Run is accepted whatever its actor,
  in versions 1, 2 and 3. Only the lifecycle of the Job is checked. Before,
  versions 1 and 3 accepted only the actor that had declared the Job
  (`not_requester` in version 3, silence in version 1). This includes the Jobs
  stored without a recorded actor.
- A version 1 finish, fail or cancel of a Job that a Run requested is now
  refused even when it is signed by the actor that declared the Job: a version 1
  command names no Run. Version 1 has no rejection answer, so the command is
  acknowledged and nothing changes. For commands on the Job that a Run
  requested itself, Runs, runners, administrators and users keep the rights they
  had. A cancel of a Job above it still reaches it.
- A version 3 cancel that names no Run on an already ended Job of a service is
  now answered as accepted to any sender. Before, another actor got
  `not_requester`, and a Job stored without a recorded actor got `job_terminal`.
  The ended Job keeps its resolution, but the cancel does what any cancel does:
  it cancels the live Jobs below it and the live restart Jobs that stem from it,
  including those that a Run requested, and it removes the Runs of that Job and
  of the Jobs below it from the agent directory, with their agents, mail
  addresses and saved state. A new version 1 or version 2 cancel still changes
  nothing on an ended Job.
- On a live Job of a service, the same cascade is now open to any sender that
  names no Run in versions 1 and 3, as it already was in version 2.
- A creation sent again under another actor is the same declaration and is
  absorbed. Before, it was rejected with `id_reuse`.
- A payload kept by Jobs that a service uploaded serves the creation of any
  service (before, only of the same actor: `payload_uploader_mismatch`). An
  identical upload repeated by another service is absorbed. An upload for an
  existing Job of a service is no longer refused with `job_exists_not_yours` to
  another service; a Run is still refused. Between Runs, and between a Run and a
  service, nothing changes: only a Run creates the Job with the payload it
  uploaded.

### Fixed

- An upload for the Job id of a manual retry or of a restart stored a second
  payload under that id, and the runner of that Job then fetched it instead of
  the payload the Job inherits. Such an upload is now judged against the
  inherited payload: an identical one is absorbed, any other is refused with
  `payload_already_uploaded`.

### Rollout

- No migration.
- 0.11.1 and 0.12.0 pods share the durable consumers. During the overlap, an old
  pod still applies the old rule to the commands it takes: it ignores a version 1
  command without an answer, rejects a version 3 command with `not_requester`,
  and rejects a creation with `id_reuse` or `payload_uploader_mismatch`. It also
  still accepts a version 1 command on a Job of a Run from the actor that
  declared it. A caller relies on the new rule only after all pods run 0.12.0.
- A second payload that was stored earlier under the id of a manual retry or of a
  restart, by 0.11.1 or by an old pod during the overlap, is still served to the
  runner of that Job. No stored payload is removed.

## 0.11.1 - 2026-12-21

Registry patch 0.11.1 of Jobs (`01a29943-3a69-7415-b4c5-a4ed51e84299`), fixing
breach `01a29943-3a4d-7c98-8ab8-77e19d550b64`: a runner frame or an
integration command holding a value PostgreSQL can never store is settled once,
and answered where the contract owes an answer, instead of being redelivered
without end. Built on
contract-jobs 0.10.0 and bc-jobs 0.14.1. No change to the GraphQL surface, the
published contract or the schema; no migration.

### Fixed

- A runner log line, a Step label or a failure report holding a NUL character
  (U+0000) — a runner copying a process's binary output sends one — was
  redelivered without end: PostgreSQL refuses a NUL in a `text` value and in a
  `jsonb` string, Jobs read the refusal as an infrastructure fault and nak'ed
  the frame, which came back at once, one ERROR line per delivery. The NUL is
  now dropped where display text and failure reports are built and the rest of
  the text is kept: the log line is stored, and the failure fact fails the Run
  as the runner reported it, its report reaching the owner without the NUL (a
  NUL in a report key becomes U+FFFD, so no entry is lost).
- A fail command (`integration.cmd.jobs.job.fail` v1, v2, v3) whose note holds
  a NUL was redelivered for ever: the note went into the `job.failed` event,
  PostgreSQL refused to stage it, Jobs nak'ed the command as for an
  infrastructure fault, and the Job stayed as it was, its producer getting no
  outcome. The note now reaches the owner without the NUL, and a repeated v3
  fail gets the failure again with its own note cleaned the same way.
- A creation holding a NUL got no outcome and was redelivered for ever: in its
  configuration or its payload, the Job could not be stored; in its runner
  type, its producer or its source, Jobs refused the key but the rejection
  named the refused value, NUL included, and could not be stored either. A
  configuration or a payload the store cannot hold is now rejected with
  `creation_rejected` under the published reason `malformed_payload`, its
  lineage and its calling Run answered like any other refusal; the producer's
  configuration and payload are never rewritten. A refused key is rejected as
  before (`invalid_segment`), the rejection naming the refused value with
  U+FFFD where its NUL was. The rejection params now echo `sourceBc` only when
  it reads as a producer key: a source that does not names no source.
- A runner failure whose `retry_after_seconds` was past what a PostgreSQL
  interval holds (about 9.2e12 seconds) was redelivered for ever, PostgreSQL
  refusing it on every delivery, and past `i64::MAX / 1000` it panicked the
  status consumer, which restarted and was handed the same frame again. The
  hint is now kept at 366 days, the longest delay Jobs schedules a retry after,
  and the failure is stored with the runner's reason.
- A value the database refuses as data (SQLSTATE class 22: a NUL, a timestamp
  or an interval out of PostgreSQL's range…) is a permanent refusal, no longer
  an infrastructure fault. A runner fact carrying one is terminated at its first
  delivery and counted in `jobs_runner_facts_discarded_total`. An integration
  command carrying one is answered where the contract owes an answer (above);
  only one that still cannot be answered is terminated, and counted in
  `jobs_commands_discarded_total`. Both were redelivered for ever before. The
  GraphQL surface answers it as before, with an internal error.
- A write race while staging an integration event in the outbox (40001, 40P01)
  is retried as contention, as for every other statement, instead of being read
  as the database being down.

### Added

- `jobs_commands_discarded_total{verb}` on `/metrics` (`create`, `cancel`,
  `finish`, `fail`, each series present from boot at 0): integration commands
  terminated without being acted on nor answered, because the store refuses a
  value they carry.

## 0.11.0 - 2026-12-10

Registry minor 0.11 of Jobs (patch 0.11.0, `01a25f57-ea16-73dd-9b02-023c425d00f8`):
the context of a Job. Built on contract-jobs 0.10.0 and bc-jobs 0.14.0.

### Added

- A Job carries a context: a small map of texts given by whoever asks for the
  Job. `integration.cmd.jobs.job.create.v4` takes an optional `context`; the
  earlier versions give none. A child Job starts with its parent's context and
  its creator may add keys; giving a parent key another value is refused
  `context_conflict`. Keys follow `[a-z][a-z0-9_]{0,63}`, values hold 1 to 256
  characters and no control character (`invalid_context`); a merged context
  holds at most 32 keys and 4096 bytes (`context_too_large`). A repeated
  creation is absorbed when every key it gives is held with the same value.
  Restarts, automatic and manual retries keep the context.
- `jobs.trigger.v3.{runner_type}` and `jobs.claim.v3.{runner_type}`: the work
  of a runner, with its context, beside the Passport. Version 2 is still served
  side by side and carries no context.
- Jobs publishes the triggers of a runner type in version 2 until it sees, on
  `JOBS_TRIGGER`, a consumer whose filter is `jobs.trigger.v3.<type>`; it then
  publishes version 3 to that type for good (table `trigger_v3_runner_types`,
  observed by a new backstop step). A version 2 trigger left unstarted once its
  type moved is withdrawn `trigger_stranded` after the reservation delay and
  its Job triggered again in version 3, at no attempt.
- The admin Job view shows `context`.
- Migration `0017_job_context`: `jobs.context`, `run_triggers.wire_version`,
  `trigger_v3_runner_types`.

### Changed

- The context is erased with the content of its Job (cancel retention, scrub);
  an erased Job reads an empty context.

## 0.10.0 - 2026-11-28

Registry minor 0.10 of Jobs (patch 0.10.0, `01a22322-e6ec-7dde-865c-f372fc1a6b2d`):
quota enforcement. Built on contract-jobs 0.9.0 and bc-jobs 0.13.0.

### Added

- `JOBS_QUOTA_ENABLED` (default `false`) and `JOBS_QUOTA_ENFORCEMENT`
  (`STOP_NEW_TOP_JOBS`, the default, `STOP_NEW_JOBS` or `STOP_AND_CANCEL`).
  Jobs does not start with another mode, whether quota is on or off, nor with
  quota on and the `JOBS_QUOTA_BLOCKED` bucket absent.
- With quota on, Jobs reads the entry of the user a new Job runs for in the
  blocked users bucket `JOBS_QUOTA_BLOCKED` (key: the user id, value
  `{"version":1,"blocked_until":"<RFC3339>"}`), which the quota service of the
  deployment writes. A user is blocked while their entry exists and its
  `blocked_until` is later than now; an expired entry, and an entry Jobs cannot
  read (with a warning in the logs), block nobody. A Job that runs for no user
  is never refused nor cancelled by quota.
  - `STOP_NEW_TOP_JOBS`: a new Job with no parent for a blocked user is
    refused; a child Job is accepted; the Jobs that exist go on, their retries
    included.
  - `STOP_NEW_JOBS`: a child Job is refused too.
  - `STOP_AND_CANCEL`: as `STOP_NEW_JOBS`, and each entry that blocks a user,
    at start or when it is written, cancels every non-terminal Job of that
    user, as an administrator's cancel does. A Job queued for that user after
    the cancel listed their Jobs — its creation read the entry a moment before
    it was written — is cancelled once its creation commits. A quota cancel
    that reaches a Job that has just ended leaves it, and its agents, as they
    are.
- A refused creation is a `creation_rejected` (version 2 payload unchanged)
  with the reason code `quota_exhausted` and `params.blockedUntil`; a refused
  runner call also leaves its refusal notice. A restart Job and a manual-retry
  successor follow the same rule at their place in the Tree: a mail that would
  wake a refused restart is delivered unread and the reply names the address
  under `restartRefused` with the reason `quota_exhausted`; a refused manual
  retry is refused `INVALID_STATE` / `quota_exhausted`.
- With quota on, every pod watches the bucket, in every mode.
- The affordances say what quota refuses, from the same decision as the
  commands: `manual_retry` of a FAILED Job is blocked `quota_exhausted`
  (`params.blockedUntil`) where the retry would be refused, in the Job views,
  the lists and their subscriptions; `restartableNow` of a listed agent
  (`list_agents` and the Tree directory) is `false` where its restart would be
  refused. When an entry is written or deleted, and when the instant it names
  passes, the views of the user's retryable FAILED Jobs receive a
  `JobAffordancesChanged`.
- The cancel entry of a Run that a quota cancel reaches, the cascade below it
  included, carries `"cause": "QUOTA_EXHAUSTED"`; every other cancel entry is
  written as before, with no cause.
- `jobs.quota_enforcement` in `PUBLISHED_LANGUAGE`:
  `{"version":1,"enabled":bool,"mode":"…"}`, written at start.
- Helm chart: `quota.enabled` (default `false`) and `quota.enforcement`
  (default `STOP_NEW_TOP_JOBS`, the schema admits the three modes only).

### Rollout

- No migration.
- Quota off (the default), nothing is refused nor cancelled, and the bucket
  is never bound and need not exist. One thing is new even then: at boot,
  svc-jobs writes `jobs.quota_enforcement` (`"enabled": false`) to
  `PUBLISHED_LANGUAGE`, and the boot depends on that write — a pod whose NATS
  credentials cannot write that key does not start. The credentials that
  already write `jobs.runner_type.*` and `jobs.dispatch_mode.*` there need the
  same right on `jobs.quota_enforcement`.
- A failure while watching the bucket ends the watch: the supervisor starts it
  again after its backoff (the pod is not ready meanwhile), and its replay
  runs every sweep again.
- To turn quota on, declare the KV bucket `JOBS_QUOTA_BLOCKED` before the pods
  start (a nack `KeyValue` resource like `JOBS_CANCEL`; a history of 1 and a
  TTL a little over a week as a backstop are enough), let the quota service
  write it and svc-jobs read and watch it, then set `quota.enabled: true`.
- Runners that read the cancel entry with contract-jobs 0.8 or earlier keep
  reading every entry: the `cause` field is ignored.

## 0.9.0 - 2026-11-17

Registry minor 0.9 of Jobs (patch 0.9.0, `01a1ea72-3bba-78c6-acab-c951e0d53f22`).

### Added

- The user surface over the Jobs that run for the caller (their
  `triggered_by`), open to any active human:
  - `jobsMyJobs(statuses: [JobsJobStatus!], first: Int = 50, after: String)`:
    their Jobs, newest first, by page, soft-deleted ones excepted. Same
    `JobsJobSummaryView` rows as `jobs`.
  - `jobsMyJobsChanged(statuses: [JobsJobStatus!], window: JobsConnectionWindowInput!)`:
    the same list live, a `JobsJobsSnapshot` then `JobsJobsDelta`s, like
    `jobsChanged`.
  - `jobsMyJob(id: UUID!): JobsMyJobView!`: one of their Jobs with its Runs,
    their failure reports and the terminal resolution. No Passport, payload,
    configuration or requester.
  - `jobsMyJobLogs(jobId, runId, first, after, last, before)`: the log lines
    of one of their Jobs, shaped like `jobsLogs`.
  - Any other Job, a soft-deleted one included, answers `NOT_FOUND` /
    `job_not_found` on the user surface.
- `jobsCancelJob` is open to the user a Job runs for. Cancelling a Job that
  does not run for the caller is refused `FORBIDDEN` / `not_job_user`.
  Administrators cancel as before.

### Changed

- Job affordances depend on the caller. `cancel` is allowed to an
  administrator, or to the user the Job runs for, and is blocked
  `not_job_user` for anyone else. `manual_retry` and `delete` are blocked
  `not_platform_administrator` for anyone who is not an administrator, and
  `force_priority` stays blocked `not_super_user`. Administrators see the same
  affordances as before.

### Rollout

- No migration. The list reads use the existing `jobs_triggered_by` index.

## 0.8.1 - 2026-11-09

Registry patch 0.8.1 of Jobs (`01a1bfed-2ac1-7ced-91e0-a06c79b955bd`).

### Added

- `JobsJobFilterInput.triggeredBy: [UUID!]`: administrators filter the Jobs
  list by the user a Job runs for. A Job matches when its `triggered_by` user
  is one of the ids given; a Job without `triggered_by` matches no user
  filter. The filter combines with the others, on the `jobs` query and on the
  `jobsChanged` subscription alike: a Job outside the filter never enters the
  window, and a Job that leaves it is removed from it.

### Rollout

- No migration: the read uses the existing `jobs_triggered_by` index. A 0.8.0
  pod refuses a request that carries `triggeredBy` as an unknown field.

## 0.8.0 - 2026-11-04

### Changed

- A source reference is no longer a uniqueness key. Jobs accepts a creation
  whose source reference another non-terminal Job already carries, and an
  administrator's manual retry whose predecessor's source reference another
  live Job carries. Before, Jobs refused the creation with `creation_rejected`
  and the code `duplicate_active_entity`, and refused the retry as a conflict.
  Every such Job is dispatched like any other. A producer that wants at most
  one live Job per entity keeps that rule on its own side. Jobs no longer
  emits `duplicate_active_entity`.
- The manual-retry affordance and the manual retry now agree: the retry no
  longer refuses for a reason the affordance did not show.
- Writing a Job with a source reference no longer locks the source row nor
  reads the live Jobs of that source.

### Added

- `jobsJobsBySource(sourceBc, sourceEntityId, first = 50, after)`: every Job
  of a source reference, terminal and soft-deleted ones included, newest first,
  as a page of `JobsJobSummaryView` with their affordances. For administrators
  only, like the other reads. The page costs two statements whatever its size.

### Deprecated

- `jobsJobBySource` answers with the newest non-terminal Job of the source
  reference, or none, and will be removed in a later minor. Read
  `jobsJobsBySource` instead.

### Rollout

- No migration. While 0.7.x pods still run, one of them may still refuse a
  creation with `duplicate_active_entity`. Nothing 0.8.0 writes is unreadable
  by 0.7.1.

## 0.7.1 - 2026-11-03

### Fixed

- A child Job whose Passport is the Passport of its parent is created, whatever
  `triggered_by` the two creations carry. Before, Jobs kept the display name of
  `triggered_by` inside the stored Passport and compared it with the Passport,
  so a runner call that sent the Passport of its parent with
  `triggered_by: null`, or with another name for the same user, was refused
  `passport_parent_mismatch`. Jobs now compares the Passport documents only;
  the display name belongs to the KnownUser alone. The parent stays the Job of
  the Run the call names.
- A root Job with a user's Passport and no `triggered_by` runs for that user and
  is capped by that user's maximum priority. Before, it was stored for that user
  but admitted under `JOBS_DEFAULT_MAX_PRIORITY`. The user whose maximum caps a
  Job is now the one the Job is stored for.
- The display name of a user is no longer replaced by its id. A creation that
  gives only the id of a user (a bare `triggered_by` id, or a user's Passport
  without `triggered_by`), an administrator whose Passport has no
  `display_name` claim, and a Job that takes its KnownUser from another Job (a
  child, a restart, a manual retry) add the user when Jobs does not know it
  and keep the name Jobs knows otherwise. Only a name a creation or an
  administrator states replaces it; a name that is the user's own id states
  none. A user Jobs knows no name for is stored, and shown, under its id, as
  before.
- A Passport is stored without a display name. A Passport stored by an earlier
  version, with one, is still read; the name is ignored there and stays on the
  KnownUser of the Job.

### Changed

- Rollout: while 0.7.0 pods still run, one of them may still refuse a
  creation on the former Passport check (`passport_parent_mismatch`, or `job_id_conflict` for a
  redelivery whose `triggered_by` states a name), since 0.7.1 stores the
  Passport without a name. Nothing 0.7.1 writes is unreadable by 0.7.0.

## 0.7.0 - 2026-11-02

### Added

- A called Job that its Caller got the answer of, and that the Caller did not
  finish, is finished by Jobs once a Run that may finish it has ended with
  success after that answer was read. The Caller got the answer when it marked
  as read the notice that the called Run completed (a sync call), or the last
  direct mail from the completed Run to the address it named (a background
  call; the last earlier mail when the restart Run sent none). The Run that may
  finish the Job is the Requester Run, or a Run acting for it through a restart.
  The latest Run of the Job and of its restart Jobs must have completed: a
  failed or cancelled Run of a restart Job does not count. Jobs does not finish
  the Job while a restart Job of it waits for dispatch, waits for a retry or has
  a live Run, nor while a restart of one of its Runs is due. It finishes the
  Job at the end of such a Run and in every backstop sweep, before the
  inactivity check, by the same path as a finish: a Caller Run that failed or
  was cancelled finishes nothing, a Job the Caller already finished is not
  finished again, a runner or a service that is not the Requester is still
  refused, and a finish sent afterwards is refused `job_terminal`. The finish
  also finishes the restart Jobs of the Job that are not terminal, in the same
  transaction, and is refused as a write race when a restart Job or a due restart
  appeared since Jobs decided. The event is attributed to the service account
  of Jobs.
- `JOBS_RETENTION_DAYS` (default `30`, from `1` to `395`) and
  `JOBS_CANCELLED_RETENTION_DAYS` (default `0`, from `0` to `395`, never above
  `JOBS_RETENTION_DAYS`). Jobs refuses to boot, naming the setting, when a value
  is not a whole number, is outside its bounds, or when the cancelled retention
  is above the retention. The chart values are `retention.days` and
  `retention.cancelledDays`.
- `jobs.runner.started.{runner_type}`: an Instance reports that it started a Run
  as a request with one reply. The request carries a start id (a UUIDv7 the
  runner makes for each start). Accepted, the Run is `STARTED` and held by that
  Instance under the start id; the same start id from the holder is accepted
  again and changes nothing while the Run has not ended. A refusal changes
  nothing and names no Job, parent, Initial Job or Passport: `run_unknown`
  (also an Instance of another runner type), `instance_unknown` (no live
  presence yet; the same request is accepted once the presence is live, and a
  final refusal always wins over it), `run_held`, `run_reserved_elsewhere`,
  `run_not_pending` (the Run or its Job has ended, also the repeat of the start
  id after the end), `malformed` (the request cannot be read: also a missing or
  wrong wire version, a missing or empty Instance key, an Instance key that is
  not a subject segment, or a start id that is not a UUIDv7).
- The start id is stored with the hold (`run_starts.start_id`, migration
  `0010_run_start_id.sql`); a Run held by the status-stream started fact has
  none.
- A mail that Jobs refuses leaves one unread mail notice at the sender
  address (item kind `MAIL_NOTICE`, notice type `REFUSED`), only when Jobs holds
  that address as an address of the sender's Run and the Run is held on the
  Instance that sends. The notice names the refused mail by its id and gives
  the reason in words; it carries no subject and names no Job. When the id
  already belongs to an accepted mail, the reason says so. A refusal that
  repeats the same refusal of the same mail leaves no second notice. A mail
  refused for its author or its source conversation leaves a notice too.
- A background call that Jobs refuses leaves one unread refusal notice
  (notice type `REFUSED`) at the caller address, in addition to the rejected
  outcome of the creation, only when the call names a Run that Jobs holds on
  that Instance and an address of that Run. The notice names the Job the call
  was to create and gives the reason in words. The same refused call sent again
  (same command id) leaves no second notice.
- The arrival doorbell is published as `integration.evt.jobs.run.item_arrived.v2`
  beside version 1. Both carry the Run, the address, the item id and the kind
  of each new item; version 1 never announces a mail notice, version 2 does
  (kind `MAIL_NOTICE`).
- GraphQL: the item kind `MAIL_NOTICE`, the notice type `REFUSED`; for a mail
  notice `jobId` is null and `mailId` names the refused mail.
- `inbox_items.source_key` and the kind `MAIL_NOTICE` (migration
  `0011_mail_notice.sql`).
- The removal of Runs from the agent directory, by the failure or the cancel of
  a Run or by the cancel of a Job, erases at once the Results addressed to the
  removed Runs and the content of a mail whose sender and every recipient are
  removed addresses (subject, body, author, source conversation and
  attachments; the mail keeps its id and its recipients, so a repeat of the mail
  is refused as another mail). A mail between a removed and a live address
  keeps its content.
- The cancel of a Job erases the Results of that Job.
- The request data of a cancelled Job (the payload in any form, the Passport and
  the runner configuration, the payload kept by Jobs and the same fields in the
  stored creation fact) is erased `JOBS_CANCELLED_RETENTION_DAYS` days after the
  cancel: in the cancel itself with the default of 0, otherwise by the backstop
  sweep. A Job cancelled before this version is erased by the first sweeps after
  the upgrade (200 Jobs per sweep, the oldest cancel first), and
  `JOBS_CANCELLED_RETENTION_DAYS` delays them as it delays any cancel; to know
  the size of that backlog before deploying, count the rows of
  `job_resolutions` whose `kind` is `CANCELLED`. A failed or completed Job keeps
  its request data; a cancel of a finished Job writes no cancel and starts no
  delay; the other Jobs of the Tree keep theirs.
- `jobs.content_erased_at`, `mails.content_erased_at` and
  `cancelled_request_data` (migration `0012_content_erasure.sql`). The first
  time Jobs erased the request data of a Job is the field `contentErasedAt` of
  the Job view, which then shows no Passport, payload or configuration; a later
  erasure never changes it.
- When the sweep erases the request data of a cancelled Job after the cancelled
  retention, it records `JobContentErased` for that Job, and the Job-detail,
  list and tree subscriptions that follow the Job receive a delta with the
  erased view (no Passport, payload or configuration, and `contentErasedAt`).
  The delta event is `JobsJobContentErasedEvent` (`erasedAt`) in the
  `JobsJobEvent` interface.
- An upload of a payload for a Job whose request data was erased, by its
  Requester, is refused `request_data_erased` (another uploader is refused
  `job_exists_not_yours` and learns nothing of the erasure), and an upload of an
  attachment for a mail whose content was erased is refused
  `mail_content_erased`.
- The cancel of a Job erases the payload kept by Jobs for that Job and for no
  other: the cancel of a manual retry leaves the payload kept for the failed Job
  it retried.
- A restart Job of a cancelled Job reads the payload kept by Jobs for that Job.
  When the Job is cancelled after its restart Job failed, the kept payload is
  gone, so a manual retry of that restart Job is accepted and the Run of the new
  Job is refused `no_kept_payload` when it asks for the payload.
- The scrub of a Tree. A Tree is scrubbed when none of its Jobs is waiting, in
  progress or about to retry, none of its Runs is live, and
  `JOBS_RETENTION_DAYS` have passed since its last activity. The last activity
  is the latest of the creation of a Job, the dispatch, the start and the end of
  a Run, the start of a Step, the due time of a retry and the resolution of a
  Job, each at the time Jobs recorded it (never the time a runner reported). A manual retry and a restart
  Job belong to the Tree of the Job they follow, so they put the clock back to
  zero. The scrub erases, for every Job of the Tree: the payloads (also the
  payloads kept by Jobs), Passports and configurations; the Results, read or
  not; the saved states; the content, author, source conversation and
  attachments of every mail of the Tree; the unread items and notices; the
  labels of the Steps and of the plan items; the log messages; and the
  parameters and the diagnostic of every failure. The same content is removed
  from the recorded events of the Jobs and from the published events kept by
  Jobs, and the name of the requester recorded with the creation is replaced by
  `erased`. Everything else stays: the Jobs with their status, runner type,
  attempt count, timestamps, parent and Initial Job, the Runs, the Steps, the
  lifecycle events, the level, Step index and time of the log lines, and the
  kind and reason code of a failure. Each Job of the Tree gets a
  `JobContentErased` delta, shows no Passport, payload or configuration, and
  shows the time of its first erasure (a Job already erased keeps its own).
  A lowered `JOBS_RETENTION_DAYS` scrubs, from the next sweep on, the Trees it
  now covers, about 200 Trees per sweep, the oldest first; a higher value restores
  nothing. A Tree whose scrub fails does not stop the sweep: the Trees behind
  it are scrubbed, and the failure is counted in `jobs_scrub_failures_total`.
- After the scrub of a Tree, a manual retry of one of its Jobs is refused
  `tree_scrubbed`, creates no successor, and the `manual_retry` affordance of
  the Job is blocked with the same reason code. No agent of the Tree can be
  restarted: its saved state is erased, so the administrator's agent directory
  of the Tree no longer lists it, and no Run of the Tree is live to send it a
  mail. A mail to a finished agent in a Tree that is not scrubbed still starts a
  restart.
- A payload kept by Jobs for a Job that is never created, and an attachment
  uploaded for a mail that is never sent, are erased `JOBS_RETENTION_DAYS`
  after the upload. A creation that names the erased payload is rejected
  `payload_not_uploaded`, and a send that names the erased attachment is
  refused `attachment_not_uploaded`. The payload kept for a Job that was
  created stays until its Tree is scrubbed.
- `tree_scrubs` and the indexes the scrub scans, among them `jobs_initial_created`
  over the Initial Jobs (migration `0013_tree_scrub.sql`). The migration adds
  the column `jobs.tree_scrubbed_at` and builds ten indexes in one transaction,
  one of them over the whole history of published integration events: the first
  boot of this version takes longer on a large history, and the pods still
  running wait on `jobs` only during the last statements of the migration.
- The Initial Job of a scrubbed Tree is marked (`jobs.tree_scrubbed_at`, migration
  `0013_tree_scrub.sql`) in the transaction of the scrub, and `jobs_initial_created`
  holds only the Trees not yet scrubbed, so a sweep reads only those.
- A Job is marked settled (`jobs.settled_at`, migration `0016_called_jobs_open.sql`) in
  the transaction of its resolution or deletion, and `jobs_called_open` holds the
  Jobs called by a Run that are not settled, so the sweep that finishes called Jobs
  reads only those. The migration fills `settled_at` for every called Job already
  resolved or deleted, which rewrites the row of each of them, and builds
  `jobs_called_open` in one transaction: the first boot of this version takes
  longer on a large history of called Jobs, and the pods still running read and
  write `jobs` only after the migration ends.
- `jobs_scrub_failures_total`: the number of Trees whose scrub failed since the
  process started, at zero from the first scrape. A series that keeps rising
  means a Tree cannot be scrubbed. A Tree that another writer holds past the bounded
  wait is left for the next sweep and is not counted.
- The sweep of uploads that no Job or mail uses and the creation of a Job from
  a kept payload (or the send of a mail with attachments) no longer race: a
  payload or an attachment is never erased while the Job or the mail that uses
  it is being created, and a creation whose payload the sweep erased first is
  rejected `payload_not_uploaded`.
- The scrub does not reach the integration events already carried by the
  stream (the stream keeps them for its own retention), nor backups, and it does
  not rewrite the display names recorded with a manual retry, a deletion, a
  forced priority or a cancellation request of a Run. An integration event still
  waiting to be published when its Tree is scrubbed is published as it was.
- A `PUSH` Run that has not started fails as permanent, with the reason
  `trigger_terminated`, when a runner terminates its trigger (`Term` on the
  trigger stream): its Job fails with that reason and no retry follows. Jobs
  stores the stream sequence of each trigger it publishes (table `run_triggers`)
  and reads the broker advisory of a terminated message of the trigger stream
  (`$JS.EVENT.ADVISORY.CONSUMER.MSG_TERMINATED.JOBS_TRIGGER.>`, a core
  subscription in the queue group `svc_jobs_trigger_terminated`) to find the Run.
  A Run that started, a Run reserved by a claim and a Run that ended are left
  unchanged. The advisory is delivered at most once: a lost advisory leaves the
  Run pending and its Job waiting. A Run dispatched before this release has no
  stored sequence and is not covered. The NATS user of Jobs must be allowed to
  subscribe to the advisory subject. The listener does not take part in
  readiness: a pod is ready whether or not the subscription is granted. The
  server refuses a subscription for want of a right without failing the call
  that made it, so the pod stays ready and no Run is failed by a termination;
  the refusal is logged at warn and counted in
  `jobs_nats_server_errors_total`. The listener subscribes again every five
  seconds only after a subscription error or the end of the subscription.
  Each termination is counted by outcome in `jobs_trigger_terminations_total`.
  The stream sequence of a trigger is stored with three attempts, and a
  termination looks for its Run for about one second before it counts the
  sequence as naming no Run.

### Changed

- The schema no longer carries a description on the fields `requestedPriority`,
  `effectivePriority` and `forcedPriority` of the Job view. The descriptions
  were: `requestedPriority`, "The level the producer requested — for a child,
  its parent's level."; `effectivePriority`, "The level the Job waits at.";
  `forcedPriority`, "The level a super user forced, when one did.".
- A cancel keeps the notice of a cancelled called Job only for a Caller that
  stays in the agent directory. When one cancel reaches a called Job and its
  Caller (a Job above both, or the restart Job of the Caller), the Caller gets
  no notice, no restart is queued for its agents and no arrival doorbell is
  published for it. A background Caller is removed when its Run or its address
  is removed; a sync Caller is removed when its Run is removed or when a restart
  Run that the cancel removes took every agent of its Run. A Caller whose agent
  stays at its Run, also when a removed restart Run added another agent, keeps
  the notice and restarts for it. A cancel of the called Job alone, or the
  called runner cancelling itself, still tells its Caller.
- The removal of Runs from the agent directory also deletes the queued restarts
  of those Runs and marks a Run that had completed as removed, so a late fact
  cannot leave a notice for it. A removed Run that had completed now answers
  `run_removed` instead of `run_ended` on the runner surface.
- A background call whose called Job is cancelled now tells the Caller by a
  `JOB_CANCELLED` notice at the caller address, whoever cancelled the Job (the
  Requester, an administrator or the runner that works the Job), as a sync call
  already did.
- A failure notice, a cancel notice, a refusal notice or a mail notice wakes a
  finished restartable agent (at its address or addressed to its Run) and, left
  unread when a Run ends with success, starts the restart at once. A cc notice
  starts nothing.
- The runner surface answers `register_agents`, `list_agents`, `mark_read` and
  `started` without waiting for a claim slot: a request that waits for its Tree
  no longer delays the others. The surface is no longer bounded in flight by
  `JOBS_CLAIM_MAX_HELD`.
- A started fact of the status stream for a Run that a claim reserved for
  another Instance is acknowledged and discarded; a
  started request with a start id for a Run held by that fact is refused
  `run_held`.
- A repeated command of the current version (version 3) gets the outcome of the
  first again. A create repeated identically, also after the Job was dispatched,
  publishes `queued.v2` again. A finish, a fail or a cancel repeated with the
  same command id by an actor that may send it publishes `completed.v2`,
  `failed.v2` or `cancel_accepted.v1` again, whatever the Job became since, and
  changes nothing: each repeat has its own event id and the correlation id of
  the repeat. The sender is checked before the repeat is answered, so an actor
  that may not send the command gets `command_rejected` and never the first
  outcome. A first command that Jobs refused is not remembered: the repeat is
  judged again, for example a create refused for a retired type is accepted
  once the type is reactivated. A cancel by the owner of a Job that has no
  recorded Requester, on a Job that the first command cancelled, gets
  `cancel_accepted.v1`, not `job_terminal`. A create repeated for a Job whose
  request data was erased compares the runner type, the producer, the parent,
  the user (by identity, not by the name shown), the initial Job, the
  Requester, the source, the maximum attempts, the priority and the call only.
  A create by a Run that declares another call mode or caller address than the
  Job holds is a reuse of the Job id, whether or not the request data was
  erased. The versions 1 and 2 of the commands keep no memory of a command id:
  a finish, a fail or a cancel answers as before, and a create that carries
  request data, for a Job whose request data was erased, is absorbed without
  an answer when its other fields match, where it was refused as a reuse of
  the Job id. The command id is stored with the resolution of the Job (migration `0014`).
- A 0.6 pod cannot read the inbox items of kind `MAIL_NOTICE`, or of notice type
  `REFUSED`, that a 0.7 pod keeps.

### Fixed

- The last activity of a Tree includes the due time of a retry of its Jobs: a
  Job cancelled while it waits for a retry due in 40 days is scrubbed
  `JOBS_RETENTION_DAYS` days after that due time.
- A payload uploaded for a Job whose Tree a scrub is erasing waits for the scrub
  and is then refused `request_data_erased`, instead of being stored on an erased
  Job. A cancel and a creation that names a kept payload take the lock of the kept
  payload before the lock of the Tree, so they no longer wait for the deadlock
  detector.
- A manual retry decided before the scrub of its Tree and committed after it is
  refused as a write race instead of putting erased content back in a Job of a
  scrubbed Tree; a retry decided after the scrub is refused `tree_scrubbed`.
  A restart decided before the scrub creates no Job.
- A read of Jobs sees one state of each Job. A read that ran while a cancel or a
  scrub committed could meet a Job with its request data erased and no
  resolution, and answered `INTERNAL` with the reason `corrupt_state`.
- The chart renders every integer environment setting as a plain integer. An integer of one
  million or more (for example `savedState.maxBytes` at its default of
  `1048576`, or a retirement quiet period of two weeks in seconds) was rendered
  in exponent form, for example `1.048576e+06`, and Jobs refused to boot with
  it. A chart value of these settings that is not a whole number, for example
  `retention.cancelledDays: 7d`, or one with a leading zero, for example
  `retention.cancelledDays: 08` (read as an octal number, so as 0), is refused when the chart
  renders.

## 0.6.2 - 2026-11-01

### Fixed

- A sync runner call whose called Job is cancelled now tells the Caller's Run:
  a notice of type `JOB_CANCELLED` with a message in plain words, whoever
  cancelled the Job (the Requester, an administrator or the runner that works
  the Job). It stays unread until the Caller sets its marker, like the other
  notices. Before, the Caller waited for an end that never came. A background
  call keeps the notices it had.
- A Caller Run that has failed or been cancelled receives no notice of any
  type: a notice that would arrive after its end is not written.

### Added

- `JobsWorkInput` takes an optional `runnerType`. When a caller names it, an
  Instance of another runner type that runs under the same instance key as the
  Instance holding the Run is refused `instance_mismatch`. A call that names no
  runner type is judged by its instance key, as before.

### Changed

- `JobsNoticeType` has a new value, `JOB_CANCELLED`.

## 0.6.1 - 2026-10-30

### Fixed

- Administrators could not see the agent directory of a Tree, which the
  sealed 0.6 gives them: `jobsTreeAgents(jobId)` reads it for the Tree of a
  Job, as the runner listing shows it (the running agents and the finished
  agents that can restart). It is a snapshot; no live delta carries it.
- The presence backstop no longer reports a live Instance lost: the bucket
  listing it compares with the open sessions can miss a key rewritten while it
  is read, and each absent key is now confirmed by a direct read before its
  session is closed and its Runs are reclaimed.
- A Run start, a queued Job, a scheduled retry and a failed Job now take the
  Tree lock as a Run end, a mail and a cc notice already did, because each of
  them can put a call notice in the inbox of a Caller's Run. An item that
  reaches an agent whose restart Run starts at the same moment is either rung
  to that Run or listed by the first read the Run makes after its start; before,
  it could be neither (`regression_ring_start_race`). One classification of what
  an event does to the inbox of a Run (`bc-jobs` `RunInboxEffect`) decides both
  the lock and the notices, and a new kind of event does not compile until it
  is classified.
- Waiting for the Tree lock is bounded (5 s), instead of holding a connection
  and the status consumer for as long as another write holds the Tree. A wait
  that ends is a distinct outcome of the runner surface, not a typed refusal:
  a GraphQL runner gesture answers a top-level error with `data: null` and
  `extensions {code: "CONFLICT", reason: "concurrent_modification"}` after
  about 5 s (every typed refusal answers `{success, reason, message}`); a NATS
  surface request (`register_agents`, `list_agents`, `mark_read`) gets no
  reply, so the runner's own request times out; a runner status fact is
  redelivered until the Tree is free. One lock acquisition waits at most 5 s
  and is not retried. A cascade (the cancel of the call children of an ended
  Run, a backstop sweep) may wait 5 s for each Tree it touches, and the status
  consumer `ack_wait` is 30 s by default, so a long cascade can be redelivered
  (idempotent). Each timeout is logged at warn and counted in
  `jobs_tree_lock_timeouts_total`. An event
  that ends a Run or writes a call notice on a Job whose Tree is unknown is
  refused (`job_not_found`) instead of going unlocked.
- A Run whose start fact was acknowledged but not yet applied is no longer
  answered `run_not_started` when the start waits for a held Tree: the gesture
  answers the conflict above, or goes on once the start is applied.
- `jobsTreeAgents` answers `job_not_found` for an unknown Job from the
  application instead of from the resolver
  (`jobsJob` still decides `job_not_found` in its resolver).

### Added

- The gauge `jobs_claims_held{runner_type}`: the claims this pod has registered
  to wait for work.

### Known gaps

- A GraphQL runner call names its Instance by key alone and carries no runner
  type, so an Instance of another runner type with the same key is not told
  apart from the Instance that holds the Run; the NATS surface names the type
  and refuses it (`e2e_runner_isolation`,
  `a_graphql_call_of_another_runner_type_with_the_same_instance_key_is_not_refused_known_gap`).
- The queue position of a call notice is measured while the Tree lock is
  held, because the notice is written in the same transaction as the Job that
  is queued: the lock cannot be released before the write ends. The cost is one
  windowed query over the waiting Jobs of the runner type per queued call, so it
  grows with the queue.

### Tests

The end-to-end suite now proves, on real Postgres and NATS, the clauses of the
sealed 0.6 tests that it proved only in part:

- A Result is kept for 7 days, erased on read, and read only by its addressee:
  a read by reference erases it, a read with keep is read again by the Run of
  the restart Job, and a later keep read moves the expiry forward.
- A Run that ends after its Job was finished still ends as usual: no retry
  starts, and a second fact for the ended Run is acknowledged and discarded.
- A Run that fails or is cancelled cancels the Jobs it created: executing,
  waiting, a restart Job and a manual-retry successor of the failed Run; a
  terminal child stays and leaves the directory; the retry keeps its own.
- A background answer comes by mail and no Result is kept: the mail reaches the
  named address and a read of a Result is refused.
- A background runner call confirms at once and sends notices: the queue
  position is sent each time the Job starts to wait, not at each change; the
  Job is not finished by its Run; a refused call creates no Job; cancelling the
  Caller's Job cancels the called Jobs.
- A bad recipient refuses the whole mail: a removed, an unknown and an
  unrestartable address, each with its reason.
- A cc recipient gets a notice, not the mail: attachments are fetched apart
  (`jobsAttachment`), and the cc notice is read when the agent next starts.
- A direct mail wakes a finished agent as a restart Job: the work carries no
  state, agent id or mail; the old Job is untouched; a later mail starts a new
  restart Job.
- A failed or cancelled Run removes everything that depends on it: saved
  state, unread notices and addresses; a mail to a removed agent is refused; the
  cancel of a terminal Job removes its Runs and cancels what lives below.
- A failed restart Run leaves the agents finished and the mail unread: only
  what the restart Run added leaves; a cancel of the Tree removes the agent.
- A failure notice wakes a finished background Caller: the restarted Caller
  reads it; a cc notice starts nothing.
- A failure report tells an agent what to decide: the message names the Job,
  the Run, the reason and that the retries are spent; `DECLARED_BY_OWNER`.
- A mail id cannot be reused for another mail: subject, body, recipients and
  attachments, and the inbox is unchanged.
- A mail names its author and its source conversation (author length,
  blank author, UUIDv7 conversation, cc notice without either).
- A payload kept by Jobs is uploaded before its Job exists, by a runner; and a
  second upload for a Job id keeps the first payload.
- A read marker keeps unread mail across a crash, in order of acceptance, for
  mail and notices.
- A restart Job keeps the parent and the Requester of its origin: Passport,
  config, payload, mode, caller address, no predecessor, no source, forced
  priority; the restart of an Initial Job is its own parent and is capped again.
- A retired type leaves the mail unread with a reason; a terminal parent
  refuses the mail and keeps a failure notice unread.
- A retry gets new agents and a restart keeps its agent ids.
- A runner uses only its own Runs, addresses and Jobs, and is refused when it
  names another Instance's key and without the runner scope.
- A sync runner call ends with the answer or the failure in the Caller's Run,
  stays in progress until the Caller finishes it, and is cancelled with it.
- Acts-for is transitive across two restarts; a plain retry gets none of it.
- Administrators do not read mail, Results or kept payloads, and see the agent
  directory of the Tree.
- Agent registration is answered and fail-closed: a refused registration
  registers nothing; an ended Run registers no agent.
- An item is announced to the Run and nothing is lost on reconnection: cc
  notices and call notices ring as mail does.
- Cancel comes from the Requester or the working runner and reaches every Job
  below; cancelling a restart Job reaches the Jobs of the Runs it acts for.
- Claim reservation waits for free capacity after a heartbeat lowers it.
- Config and payload travel apart (the config as the same JSON value), to a
  manual-retry successor too, and a reference is not read.
- Every Job has a Passport that Jobs stores and hands on unchanged: the whole
  Passport in every trigger, the implied KnownUser, `passport_user_mismatch`.
- Mail stays inside one Tree: `other_tree`, `sender_not_of_run`,
  `sender_unknown`.
- Only the Requester finishes or fails a Job, and not through an ended Run.
- Push dispatch waits for free capacity: a second Instance frees a slot, an
  expiring one publishes nothing, a draining one adds no capacity.
- Saved state: the last one counts, it has a size limit, and a restart without
  a new state keeps the earlier one.
- The Tree is always known: `initial_job_mismatch`, and every event names its
  Job, parent and Initial Job.
- The agent list shows the own Tree: running and restartable agents.
- Unread mail at the end of a successful Run starts the restart at once and is
  delivered unread; a cc notice starts nothing.
- The doorbell rings are counted by the JSON path of their payload
  (`event_type`, `run_id`, `item_id`), no longer by a text pattern.
- The tests of the backstop sweep live in `app/backstop/tests.rs` and record a
  step when its future runs.

## 0.6.0 - 2026-10-30

Requester, Passport and lineage on every job, the runner surface, the agent
directory, the restart of finished agents, the acts-for rule, the cascade to
successors, the expiry of Results, the notices to Callers and the storage of
kept payloads.

### Added

- Restart: a direct mail to a finished agent that holds a saved state starts a
  restart Job (producer `jobs`) that keeps the parent, the Requester, the
  Passport, the config, the payload, the mode and the caller address of its
  origin and stays in the Tree of the origin, an Initial Job included. A cc
  notice never starts a restart. A failure notice to a finished background
  Caller, and the end of a successful Run that leaves mail unread, start it too.
  The start is durable (`restart_wakes`), taken once under the Tree lock, and
  processed after the commit and by the backstop sweep. A retired runner type
  leaves the mail unread and the reply names the refusal; a terminal parent
  refuses the mail. A failed restart Run puts the agents back to `FINISHED` in
  the Run they came from. Migration `0008`: `directory_agents.restarted_from_run_id`,
  `restart_wakes` and the index of the restart links.
- The acts-for rule: a restart Run acts for the Runs it restarts, transitively,
  for finish, fail and cancel of their Jobs, for the Results and for the unread
  items addressed to them. A retry of the same Job does not.
- A restart Run reads the saved state of the nearest Run of its chain; a
  successful restart Run that saves its own state replaces the earlier states.
- The cancel of a Job reaches its descendants, its restart Jobs, its
  manual-retry successors and, for a restart Job, the Jobs created by the Runs
  it acts for; a cancel of a terminal Job reaches the same non-terminal Jobs and
  removes the same Runs from the directory.
- A Result is kept for 7 days from its keeping, or from a read that asked to keep
  it; the sweep erases the expired ones.
- Notices to the Caller of a runner call: accepted, queue position (each time the
  Job starts to wait), started, run completed (with the answer when it fits
  `JOBS_PAYLOAD_INLINE_MAX_BYTES`, and a reference to the Result) and job failed
  (with the report and a message). A sync call tells only the end and the
  failure, to the Run of the Caller. They ring the doorbell of the live Run and of
  the live restart Runs that act for it.
- A creation that names a kept payload is refused with `payload_not_uploaded` or
  `payload_uploader_mismatch`; a restart or a retry fetches the payload of its
  origin.
- The chart carries `savedState.maxBytes` (`JOBS_SAVED_STATE_MAX_BYTES`).

### Changed

- Only an active service account that holds `jobs:runner` reaches the runner
  surface; a human, a super user included, reaches nothing of it.
- `/graphql` no longer carries the implicit 2 MB body limit of the HTTP layer: a
  large saved state, mail or payload is refused by its own limit.
- The scope declaration labels are `jobs.service.label`,
  `jobs.service.description`, `jobs.scope.runner.label` and
  `jobs.scope.runner.description`.
- `RUNNER_SURFACE` is built from `contract_jobs::graphql_roots`.

- `job.create.v3`, `job.finish.v3`, `job.fail.v3`, `job.cancel.v3` consumers
  (durables `svc_jobs_job_{create,cancel,finish,fail}_v3`).
- Every job stores its Passport, Requester, payload and call. The first job of
  a Tree is its own parent and Initial Job; a child takes its parent's Initial
  Job and Passport.
- `queued`, `creation_rejected`, `started`, `plan_declared`, `step_started`,
  `completed`, `failed`, `cancelled` events in version 2 (parent, Initial Job,
  Requester, plain-words `message`), published beside the version 1 events;
  `command_rejected.v1` and `cancel_accepted.v1`.
- The trigger and the claim reply in version 2, on `jobs.trigger.v2.{runner_type}`
  and `jobs.claim.v2.{runner_type}`.
- A Run that fails or is cancelled cancels the Jobs it requested.
- Migration `0004`: `requester`, `passport`, `payload`, `call` on `jobs`.
- Capacity enforcement: a Run is pushed or claimed only while its runner type
  has free capacity (the declared capacity of its ready live instances minus
  its Runs that have not ended); otherwise it waits, and the end of a Run wakes
  it. Refusal `no_free_capacity`. Migration `0005`: `current_runs`.
- The agent directory: `jobs.runner.register_agents.{runner_type}` and
  `jobs.runner.list_agents.{runner_type}` answer runner requests on the core
  bus (queue group `svc_jobs_runner_surface`), fail-closed with a typed reason.
  A Run that ends with success makes its agents `FINISHED`; a Run that fails or
  is cancelled, and the cancel of a Job, remove the agents of the Run and of its
  descendant Runs for good. Migration `0006`: `directory_agents`,
  `directory_removed_runs`, `jobs.parent_run_id`.
- A BACKGROUND call is refused with `caller_address_not_held` or
  `caller_address_not_of_run` unless the address is an inbox address of the
  acting Run in the directory.

- Before a runner-surface request is refused with `run_not_started`, Jobs
  applies the start fact of that Run that the broker already acknowledged, so a
  runner may ask at once after it published the start. Jobs sends no reply
  when it fails on its own side.
- Migration `0007`: `agent_id` of the directory is any UUID; the removed
  addresses; the mails, their recipients and attachments; the inbox items
  (mail, cc notice, notice); the kept payloads; the Results; the saved states
  and the restart origins.

- The GraphQL runner surface for holders of the scope `jobs:runner`:
  `jobsUploadPayload`, `jobsPayload`, `jobsUploadResult`, `jobsReadResult`,
  `jobsUploadAttachment`, `jobsAttachment`, `jobsSendMail`, `jobsUnread`,
  `jobsMail`, `jobsSaveState`, `jobsSavedState`. Admission has a third branch:
  a request selecting runner fields only is admitted for an active principal
  holding the scope; administrators read no mail, Result or payload.
- The scope `jobs:runner` is declared to the identity service at boot
  (`SCOPE_DECLARATION_ENABLED`, default on); readiness waits for acceptance.
- `jobs.runner.mark_read.{runner_type}` marks items read for the Run that holds
  them; the doorbell `run.item_arrived.v1` rings for an item that reaches a
  live Run.
- The Job detail carries `initialJobId`, `passport`, `requester`, `call` (mode
  and caller address) and `payload` (the inline content, the form of a payload
  kept by Jobs, or the form and the reference of a payload kept elsewhere), in
  the query and in the subscription deltas.
- `JOBS_SAVED_STATE_MAX_BYTES` (default 1 MiB).
- Registration, listing and read-marking requests are bounded in flight by
  `JOBS_CLAIM_MAX_HELD`; a request of another wire version is answered
  `malformed`; the reason `run_ended` answers a request for a Run that ended.

### Changed

- Push dispatch selects the waiting Jobs within the free capacity of each
  runner type, so a saturated type neither starves the others nor keeps the
  dispatch loop spinning.
- Finishing a Job or declaring it failed no longer withdraws its live Run and
  changes nothing in the directory. A terminal fact for a live Run of a
  terminal Job ends the Run for its Instance and for the directory and leaves
  the Job as it is; the backstops also reclaim the Runs of terminal Jobs.
- A manual retry waits for free capacity like any other Job.
- The end of a Run that fails or is cancelled also cancels the non-terminal
  descendants of the terminal Jobs it requested.
- A change of the directory takes the lock of its Tree before the Job rows, on
  the writer paths as well as on registration, so a registration cannot insert
  agents of a Run that a concurrent writer removes; the capacity locks of one
  commit are taken in runner-type order.
- Removal marks only the Runs that have not ended as removed.
- The caller-address rule is one domain decision fed with the addresses the
  acting Run holds.
- A creation of a job with no parent, by version 1 or 2, is refused with
  `passport_required`.
- A creation under an ended parent is refused with `parent_terminal` in the
  version 2 rejection (version 1 keeps `parent_job_terminal`).
- Rejections are published in both generations (`creation_rejected.v1` and `.v2`).

### Fixed

- A mail or a cc notice reaching an agent whose restart Run has started rings
  that Run once; a restart Run that has not started is rung by nothing.
- The reconciliation of the presence bucket reads the open sessions before the
  announced instances, so a session opened during the listing is not reported
  lost.
- The backstop sweep is a fixed ordered list of independent steps; the due
  restarts come last, after every safety backstop, and a failing step never
  stops the others.
- A root Job is no longer its own parent when the restart obstacle
  "parent Job terminal" is read for the listing and for mail.
- A Job that finished while its Run was still live: the Run is now reclaimed when
  it overruns its maximum duration (also after the Job was deleted) and failed
  with its instance when the runner is lost; its capacity slot and its directory
  entries are released.
- A payload cannot be uploaded for a Job that already carries an inline or a
  reference payload (`payload_already_uploaded`), and a Run fetches a kept
  payload only when its Job has the kept form (`no_kept_payload`).
- Marking items read checks only the requested items.
- Saving a state takes the Tree lock, so a save no longer leaves a state behind
  a Run that was removed at the same time.
- Two uploads of the same attachment id, or two mails of the same mail id, from
  two Trees at once keep one content and one uploader; the other is refused with
  `mail_id_reused`.
- The caller address of a background call is checked again under the Tree lock
  of the calling Run in the transaction that creates the Job.
- The runner claim is read as `ClaimV2`; a Job whose Passport is missing is not sent
  to a runner, neither pushed nor served by a claim: its Run fails permanently
  with `passport_required`. This includes a Job stored before 0.6, which holds no
  Passport.
- The bus refusal of `mark_read` is a `MarkReadRefusal`, which cannot hold
  `job_not_of_run`.
- The runner calls reach the store through the `bc-jobs` ports; the GraphQL
  resolvers of the runner surface no longer import the Postgres adapter, and the
  mail result types are split from the content result types.
- The restart of a finished agent is decided once: the listing, the delivery of
  a mail and the wake read the same facts (including "a restart Job of this
  agent is live") through `decide_restart_wake`. While a restart Job is live the
  agent is not offered as restartable, a new mail is accepted and waits unread,
  and no second restart is started. A wake for a retired runner type or a
  terminal parent is no longer queued.
- A restart wake that cannot be served no longer stops the backstop sweep: the
  safety backstops (run duration, lost claims, stranded triggers, inactivity)
  run first, the purge of expired Results and the restart wakes follow
  independently, each failed wake stays queued and the next one is tried, and a
  mail that is stored never fails because its restart could not start. Every
  step of the sweep runs whatever an earlier one returned; the sweep reports the
  first failure after all of them ran.
- The saved state and the kept payload of a restart chain are found however
  many restarts the chain holds; the 64-link ceiling is gone.
- The presence reconciliation reads the open sessions before the presence keys,
  so a session opened in between is not reported lost.
- The answer of a synchronous call rides in the notice by the same measure as an
  inline payload (`InlineAnswer`).
- The runner scope is decided by `PrincipalFacts::guard_holds_runner_scope`; the
  GraphQL edge only reads whether the scope is held.
- The fake runners of the end-to-end suites keep refreshing their presence after
  a failed refresh, and the contended scenarios run on a multi-thread runtime.
- Migration `0009_result_expiry`: `job_results.expires_at` (backfilled from the
  last read or the keeping, plus seven days) and its index; the purge is a
  range delete on it.

### Removed

- The claim subject `jobs.claim.{runner_type}` and the trigger subject
  `jobs.trigger.{runner_type}` are no longer served or published.

## 0.5.1 - 2026-10-29

Background NATS consumers recover from a bus outage of any length, on their
own. No change to the GraphQL surface, the published contract or the schema.

### Fixed

- A supervised background task (the command consumers, the runner status,
  log and presence consumers, the claim responder, the outbox relay…) was
  restarted at most `JOBS_TASK_RESTART_BUDGET` (10) times in a row, then given
  up for good. Any NATS outage longer than that — about two minutes on the
  shipped backoff — left the pod NOT READY until an operator restarted it,
  while `/livez` kept answering, so Kubernetes never did: no job was created,
  cancelled, completed or dispatched in the meantime. A task is now restarted
  for as long as the process lives; once the bus is back every task binds
  again and `/readyz` turns ready by itself. Readiness keeps its meaning (a
  task is down from the end of an attempt until it binds again) and `/livez`
  stays independent of the bus.

### Changed

- Each restart wait is drawn within `[backoff / 2, backoff]` (still doubling
  from `JOBS_TASK_RESTART_INITIAL_BACKOFF_MILLISECONDS` and capped at
  `JOBS_TASK_RESTART_MAX_BACKOFF_SECONDS`), so the tasks one outage drops do
  not hit the bus back in the same instant. An attempt that lived
  `JOBS_TASK_STABILITY_SECONDS` still starts the backoff over.
- A lost task is logged once per attempt at `warn` (task, attempt, next delay,
  cause; `error` for a panic), and its recovery at `info` with how long it was
  down.

### Added

- Metrics `jobs_background_task_up{task}` (1 while a supervised task is bound
  to its source of work, 0 while it is down) and
  `jobs_background_task_restarts_total{task}`, both exposed from boot.

### Removed

- `JOBS_TASK_RESTART_BUDGET` is no longer read. A deployment that still sets
  it is unaffected; drop it from its environment.

## 0.5.0 - 2026-10-29

Administrators read users' maximum priorities. Additive: every 0.4 behaviour
is kept, except the refusal of a clear that has nothing to clear (below).

### Added

- `jobsUserMaxPriorities(userIds: [UUID!]!): [JobsUserMaxPriority!]!` —
  platform administrators read, for the users they name, the maximum priority
  that applies to each: `maxPriority`, and `isDefault` when it is
  `JOBS_DEFAULT_MAX_PRIORITY` rather than the user's own. A user Jobs has
  never observed reads at the default. Each user is answered once, in the
  order first asked for; at most 200 users per read (`value_too_long`), and a
  user id that is not a UUIDv7 refuses the read (`not_uuid_v7`). There is no
  listing of every user.
- Each entry carries the caller's affordances `set_max_priority` and
  `clear_max_priority`, decided by the very guards `jobsSetUserMaxPriority`
  and `jobsClearUserMaxPriority` enforce: both are super-user gestures
  (`not_super_user` otherwise), and clearing is blocked
  `no_max_priority_set` (params `userId`) while the user has no maximum of
  their own.
- `jobsUserMaxPrioritiesChanged(userIds: [UUID!]!)` — the same read as a
  subscription: a `JobsUserMaxPrioritiesSnapshot` equal to the query, then a
  `JobsUserMaxPriorityDelta` carrying the complete new view of a watched user
  each time their maximum changes. Changes of unwatched users, a change that
  leaves the view as it was, and a change no later than the view already sent
  (ordered by the user's revision) push nothing.

### Changed

- `jobsClearUserMaxPriority` on a user who has no maximum of their own is
  refused `no_max_priority_set` (`INVALID_STATE`, params `userId`) instead of
  being acknowledged as a no-op, so the mutation and its affordance agree —
  as `jobsClearRunnerTypeMaxRunDuration` already does with
  `no_max_run_duration_set`.

### Fixed

- `jobsMyMaxPriorityChanged` could push a stale maximum right after its
  snapshot: a change committed before the snapshot was read but delivered
  after it. The snapshot now carries the user's revision and a change no later
  than it is dropped.

## 0.4.0 - 2026-10-26

Priorities and claim-based dispatch. Every 0.3 behaviour of a `PUSH` runner
type is kept; what changes for it is the order its waiting jobs are published
in.

### Added

- **Priorities.** A job requests a level from 1 (lowest) to 5 (highest), 3 by
  default, and waits at an effective level capped by the maximum of the user
  it runs for — or by `JOBS_DEFAULT_MAX_PRIORITY` (default 3) when that user
  has none or the job runs for nobody. A child job requests and waits at its
  parent's effective level. A manual-retry successor copies its predecessor's
  request, capped again (a forced level is not copied).
- Super-user mutations `jobsSetUserMaxPriority`, `jobsClearUserMaxPriority`
  and `jobsForceJobPriority`. Setting a maximum accepts any user id, observed
  by Jobs or not. A change of a user's maximum recalculates their waiting,
  non-forced root jobs and the waiting, non-forced descendants inheriting from
  them; forcing a job also forces every waiting descendant, forced earlier or
  not (the latest force on an ancestor wins). A
  descendant reached by either cascade records the inherited level as both its
  request and its effective level. A forced level holds until forced again.
- The user surface: `jobsMyMaxPriority` and `jobsMyMaxPriorityChanged`
  (snapshot, then every change), open to any active human and to nothing else.
- Job views carry `requestedPriority`, `effectivePriority` and
  `forcedPriority`; job affordances carry `force_priority`; job streams carry
  `JobsJobPriorityForcedEvent` and `JobsJobPriorityRecalculatedEvent`.
- **Dispatch order.** Highest effective priority first; within a level, strict
  round-robin between root jobs (least recently served root first, then the
  root whose oldest waiting job is oldest); then creation time. Both modes.
- **`CLAIM` dispatch mode** per runner type: instances claim their next run on
  `jobs.claim.{runner_type}` (core NATS request/reply, queue group
  `svc_jobs_claims`, served by every pod). A claim is held open up to
  `JOBS_CLAIM_MAX_WAIT_SECONDS` (default 30); the job is locked with
  `FOR UPDATE SKIP LOCKED` and its run created reserved to the claiming
  instance before the reply leaves. A claim repeated under the same `claim_id`
  is answered with the run already reserved. A reserved run not started within
  `JOBS_CLAIM_RESERVATION_SECONDS` (default 60) fails as transient with
  `claim_lost` and gets a cancel entry. A waiting job of a `CLAIM` type is
  cancelled in the ledger only; a reserved run is told to stop through the
  cancel bucket.
- **Per-runner-type settings**: `jobsSetRunnerTypeDispatchMode` and
  `jobsSetRunnerTypeMaxRunDuration` (platform administrators), the
  `dispatchMode` and `maxRunDurationSeconds` fields, the `set_dispatch_mode`
  and `set_max_run_duration` affordances, and the
  `RUNNER_TYPE_DISPATCH_MODE_CHANGED` / `RUNNER_TYPE_MAX_RUN_DURATION_CHANGED`
  fleet event kinds. A change applies to runs dispatched afterwards: a run
  carries the maximum duration it was dispatched with.
- `integration.cmd.jobs.job.create.v2` on its own durable
  (`svc_jobs_job_create_v2`): v1 plus an optional `priority`; out of range is
  rejected with `invalid_priority`. v1 is unchanged and requests 3.
- A child admitted under a forced parent is born forced at the parent's forced
  level (requested, effective and forced alike).
- Each pod holds at most `JOBS_CLAIM_MAX_HELD` (default 1024) claims open and
  answers a claim beyond that `busy` with `retry_after_ms`. A queued job wakes
  one held claim of its type; the pod keeps one retry timer per type, which
  wakes one held claim when the earliest retry falls due.
- A closed set of seven claim refusals: `instance_unknown`, `not_claim_mode`,
  `instance_draining`, `runner_type_retired`, `claim_spent`,
  `malformed_claim` (a nil `claim_id` is malformed) and `busy` (the pod could
  not hold the claim, or its store failed: repeat the same claim after
  `retry_after_ms`). An infrastructure error on the claim path is answered
  `busy`, never with an empty reply and never `instance_unknown`.
- Backstop `trigger_stranded`: a run published as a trigger, neither started
  nor reserved `JOBS_CLAIM_RESERVATION_SECONDS` after its type switched to
  `CLAIM`, is cancelled without counting as an attempt — its job waits to be
  claimed, the claimed run takes the same attempt number, no retry is
  scheduled. `JobsRun.cancellationReason` names the reason.
- `jobsClearRunnerTypeMaxRunDuration` returns a type to the service default,
  with the `clear_max_run_duration` affordance (blocked with
  `no_max_run_duration_set` while the type has none of its own) and the
  `RUNNER_TYPE_MAX_RUN_DURATION_CLEARED` fleet event kind.
- The KV offer `jobs.dispatch_mode.{runner_type}`
  (`{version, runner_type, dispatch_mode}`) for every active or deprecated
  type, written after each switch and reconciled at boot and periodically. The
  `jobs.runner_type.` entry is unchanged.
- A job that goes back to waiting (a retry, a withdrawn trigger) re-derives its
  effective priority from the current cap or its parent; a forced job keeps
  its force. A change of `JOBS_DEFAULT_MAX_PRIORITY` applies to new admissions
  and to these re-derivations only.
- Migration `0003_priority_and_claim.sql`. Existing jobs read as requesting
  and waiting at 3 (column defaults, no table rewrite: checks and the root
  foreign key are added `NOT VALID`, then validated). Existing runner types
  read as `PUSH` and store no maximum duration of their own: they show and
  apply `JOBS_RUN_MAX_DURATION_SECONDS`. Existing runs answer to the service
  default. New tables `user_max_priorities`, `run_reservations`,
  `waiting_jobs`, `root_dispatch_turns` and `unstarted_pushed_runs`. The
  uniqueness of a job's attempt numbers and of a retry schedule's consumer now
  holds among the runs that count (partial unique indexes), and `job_states`
  counts those runs only.
- The access paths `waiting_jobs` and `unstarted_pushed_runs` are filled and
  repaired from the ledger at boot and on every backstop sweep, which covers
  the facts a 0.3 pod records during a rolling update. The drift is read
  without locks; only drifted jobs are locked and fixed, so the sweep never
  makes a claim skip a correct waiting job. Pre-0.4 lineages find
  their root by walking their parents; `jobs.root_job_id` is not rewritten.

### Changed

- `JOBS_RUN_MAX_DURATION_SECONDS` is the maximum of every runner type that has
  none of its own, not a single fixed maximum. Keep the `JOBS_CANCEL`
  bucket TTL above the largest maximum any type is set to.
- The run-duration backstop holds each run to the maximum it was dispatched
  with.
- `JobsManualRetryStartedEvent.runId` is nullable: the successor of a `CLAIM`
  type has no run until it is claimed. `JobsRun.instance` names the reserving
  instance of a claimed run before it starts; `JobsRun.reservedAt` and
  `JobsRun.maxRunDurationSeconds` are new.
- The GraphQL door admits an active human who is not a platform administrator
  for the user surface alone; every other request of theirs is still refused
  `FORBIDDEN` before a resolver runs.
- `job.queued.v1` is unchanged.
- No preemption: a started run is never interrupted for a higher priority.
- A cancellation re-reads, under its locks, the descendants it decided on and
  starts over when the tree grew meanwhile.
- Admission re-checks the priority facts it decided on under a shared lock on
  the user or on the root of the parent's tree and then the parent; a parent
  settled in the meantime refuses the child with `parent_job_terminal`.
  Forcing and a change of maximum lock what they reach before deciding each
  row. Every writer locks the root of what it touches first, then the rest by
  id.
- Claims consider only the head of each (root, level) and lock the waiting
  row, then the job row, with `SKIP LOCKED`; claim timing uses the database
  clock. The push pass reads the same index in order.
- The list and job subscriptions take facts in batches (one store read per
  batch) and send a fresh snapshot when a batch carries more than 64 facts
  for them; the job tree is read once per batch, whole — never patched from
  the facts in hand, since one transaction's facts may span two batches. A
  fact-triggered push pass waits `JOBS_DISPATCH_MINIMUM_WAKE_MILLISECONDS`
  after the previous one.
- Startup refuses `JOBS_CLAIM_RESERVATION_SECONDS` not above
  `JOBS_CLAIM_MAX_WAIT_SECONDS`.

### Known limitations

- Switching a runner type from `PUSH` to `CLAIM` does not withdraw triggers
  already published; one consumed by a remaining push instance runs, one left
  unstarted is cancelled as `trigger_stranded` and its job is claimed.
- `jobs.trigger.{runner_type}` carries the deprecation intent of the contract;
  no deletion version is set yet.
- `contract-jobs` 0.6.0, `bc-jobs` 0.6.0.

## 0.3.4 - 2026-10-17

Dependency re-pin maintenance release. No wire, schema, migration or
configuration change for consumers.

- Every `br-rust-common` dependency moves from the legacy workspace tag
  `v1.3.0` to the per-crate tags `{crate}/v{version}`: `br-core-auth`,
  `br-core-events`, `br-core-integration`, `br-util-axum-readiness`,
  `br-util-graphql`, `br-util-observability` and `br-util-nats-fabric` at
  `0.1.0`, `br-util-postgres` at `0.1.1`. `br-test-harness` moves from
  `v1.2.0` to `br-test-harness/v0.1.1` (same features: `e2e-db`, `server`,
  `spawned-nats`). The workspace resolves one copy of each `br-*` crate.
- Why: a service built on `br-service-engine` 0.4.2 (svc-threads) names the
  `br-rust-common` types at per-crate tags. `contract-jobs` 0.5.0 pinned
  `br-core-integration` at `v1.3.0`, so such a service resolved two copies of
  `CommandCoords` / `EventCoords`. `contract-jobs` 0.5.1 carries the per-crate
  pins; consume it at the git tag `contract-jobs/v0.5.1`.
- `bc-jobs` and `contract-jobs` move to 0.5.1 (patch): public API and wire are
  unchanged.
- `br-util-postgres` 0.1.1 validates the database URL from the authority only
  and refuses a URL with no scheme, a foreign scheme or no explicit host. Its
  `ensure_app_role` refuses an empty password (it used to clear the role
  password silently), stores a SCRAM-SHA-256 verifier computed in the process
  instead of sending the clear password, and both `ensure_app_role` and
  `grant_app_access` run under advisory locks so replicas starting together no
  longer race. The DSNs the e2e fixtures build name an explicit host, so
  nothing is refused there. A deployed `DATABASE_URL` / `DATABASE_URL_OWNER`
  must name its host explicitly, and a `JOBS_APP_PASSWORD` that is set but
  empty now fails the boot instead of clearing the `jobs_app` password.
- Lockfile: `rustls` 0.23.45 -> 0.23.46 (RUSTSEC-2026-0346 to -0349) and
  `quinn-proto` 0.11.16 -> 0.11.19 (RUSTSEC-2026-0338 to -0342, listed in
  `Cargo.lock` only and not compiled). New transitive crates come from
  `br-util-postgres` 0.1.1 (`postgres-protocol` and its digest stack).
- The lockstep publish republishes chart `br-svc-jobs` at 0.3.4;
  `charts/br-svc-jobs/Chart.yaml` is not edited, `scripts/publish.sh` stamps it.

## 0.3.3 - 2026-09-28

Security release, lockfile bump only. No source, wire, schema, migration or
configuration change for consumers.

### Security

- `cargo update -p rustls-webpki -p rustls`: rustls 0.23.43 → 0.23.45,
  rustls-webpki 0.103.14 → 0.103.15 (RUSTSEC-2026-0285, CVSS 5.3: TLS 1.3
  handshake messages accepted across encryption-level boundaries). Every
  rustls path in svc-jobs is a TLS client: `sqlx-core (tls-rustls)` to
  Postgres and `async-nats → rustls` to NATS.
- chacha20 0.10.2, spin 0.9.9 and event-listener 5.4.2 are already clean. The
  only advisory left in `cargo audit` is RUSTSEC-2023-0071 (rsa): it is listed
  in `Cargo.lock` only and not compiled. Its ignore in `deny.toml` now records
  the upstream status with the date it was checked (2026-09-28: no fixed rsa
  version), as the file's own policy requires.
- The lockstep publish republishes chart `br-svc-jobs` at 0.3.3 with unchanged
  templates and values. `charts/br-svc-jobs/Chart.yaml` is not edited:
  `scripts/publish.sh` stamps `version` and `appVersion` from the crate version
  when it packages the chart.

## 0.3.2 - 2026-09-08

Dependency-bump maintenance release. No wire, schema or behaviour change for
consumers.

- Rebuilt on `br-rust-common` v1.3.0 (from v1.2.0) and the `br-e2e-harness`
  test harness v1.2.0 (from v1.1.3). Both are additive minor releases; the
  service source is unchanged and every gate is green on the new pins.
- `bc-jobs` and `contract-jobs` move to 0.5.0 (minor, not patch): their public
  API surfaces `br-rust-common` types — the `bc-jobs` ports and domain
  references expose `br_core_events` types, and the `contract-jobs`
  `integration` feature returns `br_core_integration` coordinate types — so a
  rebuild on a new `br-rust-common` is a contract-relevant change for their
  consumers. The `contract-jobs` default (runner) footprint pulls no
  BotResources library and stays byte-identical.
- Helm chart realigned to 0.3.2 (`version` and `appVersion`) with the crate.

## 0.3.1 - 2026-09-01

### Changed

- The failure kind a runner declares on a terminal fact is now a closed
  vocabulary in the published contract (`contract-jobs` 0.4.0): `TRANSIENT` or
  `PERMANENT`, absent still meaning permanent. The offer always said so; the
  type said `Option<String>`, so a runner could publish any word, compile, ship,
  and have its terminal fact discarded by the receiver — a job left in progress
  with nothing to end it, as happened in dev on 2026-08-25 with
  `"kind": "scaffold"`. Wire-identical for a conforming runner; a
  non-conforming one now fails to compile.

### Added

- `jobs_runner_facts_discarded_total{fact}` on `/metrics`: the count of runner
  facts this service could not read or accept, acknowledged and dropped. A
  discarded terminal fact leaves a run open until a backstop reclaims it, and a
  warning line is not something an operator can alert on.
- A regression scenario against real infrastructure: a terminal fact naming a
  kind outside the vocabulary leaves the job untouched, raises the counter, and
  does not park the status stream — the next conforming fact still lands.

## 0.3.0 - 2026-08-27

### Added

- Version 2 of the `job.cancel`, `job.finish`, and `job.fail` integration
  commands, each on its own durable consumer while the version 1 cursors and
  behavior remain untouched.
- Real-infrastructure coverage proving the version boundary: a non-owner is
  refused by version 1 and may declare the same lifecycle transition through
  version 2, with actor metadata preserved as attribution on the emitted fact.
- Release pipeline integration with the production Services registry:
  `scripts/registry-gate.sh` (sealed-and-not-implemented gate at PR time,
  pre-build, and pre-push), `scripts/registry-docs.sh` (procedural SDL + DB
  schema posed from the built artifacts before the image push), and
  `scripts/registry-implement.sh` (image record + advisory implemented-flip
  probe after the push). CI/CD only — no service behavior changes.

### Changed

- Version 2 resolution commands authorize no producer ownership inside Jobs.
  The integration fabric owns admission; Jobs validates only its lifecycle
  invariants and records the envelope actor as the declarant. Version 1 keeps
  its legacy envelope-actor/owner coherence guard for compatibility.

## 0.2.0 - 2026-08-21

### Added

- Runner types are durable lifecycle entities (`ACTIVE`, `DEPRECATED`,
  `RETIRED`) with administrator mutations, backend-owned action affordances,
  and complete snapshot-then-delta fleet updates.
- Active and deprecated runner types are projected to Published Language under
  `jobs.runner_type.{runner_type}`. Retirement retracts the entry; boot performs
  a full repair pass so a missed post-commit KV write is recoverable.
- PostgreSQL migration `0002_runner_type_catalog.sql` separates historical Job
  routing keys from registered aggregates and backfills only types proven by
  historical presence.
- A durable timer emits `RunnerTypeBecameRetirable` when the retirement quiet
  period elapses without another state transition. Its interval is
  `JOBS_RUNNER_TYPE_IMPACT_INTERVAL_SECONDS` (default 60 s). The decision is
  per runner type: a sweep that comes back after an outage consumes every
  overdue impact of a type together and emits the fact once.
- `JOBS_CATALOG_RECONCILE_INTERVAL_SECONDS` (default 30 s) configures the
  reconciliation that repairs the whole published runner-type prefix. The Helm
  chart surfaces it alongside the other runner-type knobs.
- `JOBS_RETIREMENT_QUIET_PERIOD_SECONDS` (default 86400) configures the quiet
  period a deprecated runner type must observe before it may retire. The
  Helm chart surfaces it, and the sweeper ages the stored terminal instant
  against the configured value at read time — nothing is materialized.

### Changed

- Retired types refuse new jobs and dispatch while still recording presence.
  Reactivation from retired requires a live instance; retirement requires a
  deprecated type, no non-terminal jobs, and the configured quiet period after
  the latest terminal run.
- **A runner type no instance has ever announced no longer appears in
  `jobsFleet` or `jobsFleetChanged`.** A key referenced only by a job is a
  routing entry, not a registered aggregate: it has no lifecycle, no fleet and
  no affordances to answer with. A job may still be created against it and
  waits, as before — there is simply no fleet row standing for it until the
  first instance announces itself.
- Reactivation refused on an already-active runner type answers
  `runner_type_already_active` instead of `runner_type_not_deprecated`, which
  was misleading: a retired type is reactivatable too.
- Published Language writes happen after their transaction commits — never with
  a transaction held open across the KV round-trip — and only for a fact that
  moves a lifecycle: a job commit, a heartbeat or a status flip cannot change a
  runner type's lifecycle and no longer touches the bucket. Two pods writing the
  same key are not ordered against each other; convergence is by reconciliation,
  which also repairs a write lost to a crash. A bucket outage removes the pod
  from readiness, and only a complete reconciliation puts it back — a single-key
  projection can lower readiness, never restore it.
- **Readiness now means every background task has bound its source of work.**
  A supervised task used to count as up from the moment it was spawned, so the
  pod could report READY while a task was still opening its subscription, and a
  restart restored readiness before the retry had re-established anything. Each
  task now starts out down and signals establishment itself — the presence watch
  after its KV watch exists, the durable fact listener after `LISTEN` is bound,
  the JetStream consumers after their durable is bound, the timer loops at
  entry. `GET /readyz` stays DOWN, naming the task, until all of them report in.

### Fixed

- **One unreadable stored runner type no longer takes the whole fleet down.**
  A presence session whose status row was unreadable failed `jobsFleet` and
  every fleet delta for every runner type. An unfiltered listing now leaves
  that one type out and logs the corruption with its code, while asking for
  that type by name — and every command path — still fails explicitly: the
  state that cannot be loaded is still refused, it just no longer takes its
  neighbours with it.
- **A runner announcing itself during a gap in the presence watch is no longer
  invisible until its next heartbeat.** The watch replayed nothing: a presence
  entry written while the watch was being established — at boot under load, or
  across a supervised restart — was missed for good, because reconciliation only
  closes sessions whose KV entry vanished, never the reverse. The watch now
  replays the last entry per key (deletes included) before live updates;
  processing was already idempotent, so a replayed entry for a known session
  produces no event. Combined with the readiness change above, a subscriber
  connected to a READY pod can no longer sit on a snapshot that never moves.
- **A dropped `LISTEN` connection no longer leaves subscribers on a live but
  silent stream.** The durable fact listener used `PgListener::recv`, which
  reconnects on its own and loses every `NOTIFY` raised while it was away —
  the connection came back, the subscriptions stayed open, and the deltas for
  that window were simply gone. The listener now surfaces the loss, so the
  supervisor restarts it, its teardown ends every subscription, and clients
  reconnect onto a fresh snapshot while readiness is DOWN in between.

## 0.1.1 - 2026-08-19

### Fixed

- **The service survives a restart.** `svc-jobs` provisioned its runtime role
  unconditionally at boot: `ensure_app_role` guards its CREATE with `IF NOT
  EXISTS` but then runs `ALTER ROLE jobs_app PASSWORD …` every time. Under
  PostgreSQL 16 (`createrole_self_grant=''`) that ALTER is denied on every boot
  after the first — the implicit membership `jobs_owner` gains by creating
  `jobs_app` is revoked by the CNPG roles reconciler, and CREATEROLE alone no
  longer confers authority over a role the grantee holds no ADMIN OPTION on.
  The first boot succeeded and every later one failed
  `permission denied to alter role`, exiting the pod into CrashLoopBackOff
  behind a stuck rollout. Boot now probes whether `jobs_app` already accepts the
  configured password and skips provisioning when it does; a probe failure that
  is not credentials-class (`28P01` / `28000` / `3D000`) fails the boot loudly
  rather than falling through to the denied ALTER. This is the guard the
  sibling services already carry, ported unchanged.

## 0.1.0 - 2026-08-17

First release — the complete service, verified end to end against real
PostgreSQL and real NATS JetStream by the twelve sealed registry scenarios.

### Added

- `contract-jobs` 0.1.0 — the published language: integration command/event
  subjects and typed payloads, the runner-transport wire (trigger, status, log,
  cancel-bucket and presence shapes, stream and bucket names), and the validated
  `SubjectSegment` grammar that keeps every rendered subject narrow.
- `bc-jobs` 0.1.0 — the pure domain: the Job and RunnerType aggregates, their
  commands, events, affordances and policies, with double-barrier invariants
  (every rule enforced at write time and re-validated at hydration).
- `svc-jobs` 0.1.0 — the service binary: PostgreSQL adapters and migrations
  realising the sealed 0.1 schema, the GraphQL admin edge serving the sealed
  SDL (platform-administrator only), the integration bus over
  `br-util-nats-fabric` (four durable command consumers, transactional outbox
  for the eight published events), the confined runner transport (trigger
  publication and withdrawal, status and log consumption, desired-state cancel
  bucket, presence watch), and the supervised dispatch and backstop loops.
- **Who may resolve a job**: `job.finish`, `job.fail` and `job.cancel` are
  accepted only when the command envelope declares the same actor that declared
  the job, inherited along a manual-retry chain so a successor answers to the
  actor that declared its origin. In practice the parent's runner finishes,
  fails or kills its child; the producing bounded context resolves the root it
  declared; platform administrators act through the restricted GraphQL surface.
  This is a coherence rule between self-declared identities, not an
  authentication: nothing on the bus verifies the actor a publisher writes into
  its envelope. Trust on the bus is rooted in NATS access — first-party
  publishers on a network-isolated segment — and impersonation there is out of
  scope by design.
- A presence entry announces `READY` or `DRAINING`. A `DRAINING` instance stays
  live and keeps the runs it already carries, but is excluded from its runner
  type's availability: while every live instance of a type drains, the type
  reports unavailable and dispatch waits instead of publishing a trigger nobody
  would take.
- A presence entry also declares a `capacity` (required, at least 1): how many
  runs the instance carries at once. It is declarative — dispatch stays
  pull-based and capacity never gates delivery — and feeds the fleet reads: an
  instance is busy once its runs reach its declared capacity, and a runner type
  totals the capacity of its live, non-draining instances.
- A presence entry this service refuses — unreadable, carrying an unknown status
  code, or declaring a capacity outside the range the domain accepts — is never
  read as `READY`, and never silently dropped. A live instance that wrote it is
  recorded as `DRAINING`: it keeps its session and the runs it carries, takes no
  new work, and comes back into service on the next entry the domain accepts. An
  entry naming no live instance is ignored. Either way the refusal is logged
  with its code.
- Release tooling: `scripts/publish.sh` (static-musl cargo-zigbuild build,
  multi-arch image `ghcr.io/botresources/br-svc-jobs` + Helm chart
  `charts/br-svc-jobs`, image-first tag-after), the Dockerfile, and the
  per-crate `cargo-semver-checks` gate on `contract-jobs` in CI.

### Known limitations of 0.1

- **A run trigger lost after commit is not reclaimed.** The trigger is published
  to the runner transport after the transaction commits; a publish failure is
  logged and the job stays `IN_PROGRESS` with a dispatched, never-started run.
  Neither the run-duration backstop (which requires a start) nor the inactivity
  backstop (which requires no active run) picks it up. Recovery is a
  cancellation or a manual retry.
- **A presence loss seen on the watch names no session on the wire.** The
  watching pod pins the session it reads from the fleet on its first attempt,
  so a pod delayed between that read and its write can still close a session
  that replaced the one it observed — a narrow multi-pod window. The damage is
  bounded to that session's own window (the reclaim only takes runs started
  inside it). Carrying a runner boot identity in the presence entry closes the
  gap and is a 0.2 contract change.
- **`run_logs` partitions run from 2026-01 to 2030-12.** A log line whose
  timestamp falls outside that window fails to insert, and the log consumer
  reads that failure as an infrastructure failure: the line is never terminated
  — it is negatively acknowledged and redelivered indefinitely (the delivery
  budget is unlimited) until partitions covering it are declared. Lifecycle
  facts are unaffected. Declare the next partitions before the horizon;
  `JOBS_LOG_PARTITION_HORIZON_WARNING_DAYS` makes the boot log the remaining
  margin as an `error!`.
- **A job addressed to a runner type that never appears waits indefinitely.** It
  stays `PENDING`, with no run, no deadline and no expiry: the inactivity
  backstop watches `IN_PROGRESS` jobs and nothing reclaims a pending one. The
  wait ends when an instance of that type finally connects, or when someone
  cancels the job. This is intended — jobs never invents a failure for work a
  fleet may still take — but a producer that wants a deadline must impose it
  itself.
