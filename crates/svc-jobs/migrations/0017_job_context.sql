-- Jobs 0.11: the context of a Job, and the version of the trigger each Run was
-- published with.
--
-- Schema only: no existing row is rewritten. Every column added has a constant
-- default, and its CHECK is added NOT VALID then validated in a separate
-- statement. Existing Jobs read as having an empty context, existing triggers
-- as published in version 2, the only version earlier pods publish.

ALTER TABLE jobs
    ADD COLUMN context jsonb NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE jobs
    ADD CONSTRAINT jobs_context_object
        CHECK (jsonb_typeof(context) = 'object') NOT VALID;

ALTER TABLE jobs VALIDATE CONSTRAINT jobs_context_object;

ALTER TABLE run_triggers
    ADD COLUMN wire_version smallint NOT NULL DEFAULT 2;

ALTER TABLE run_triggers
    ADD CONSTRAINT run_triggers_wire_version
        CHECK (wire_version IN (2, 3)) NOT VALID;

ALTER TABLE run_triggers VALIDATE CONSTRAINT run_triggers_wire_version;

-- The runner types Jobs has seen a consumer of the version 3 triggers for, on
-- the trigger stream, and when it first saw one. Jobs publishes version 3 to
-- such a type from then on, never version 2 again. Keyed by the type key, so
-- that a consumer seen before the first Job of its type is kept.
CREATE TABLE trigger_v3_runner_types (
    type_key text PRIMARY KEY,
    observed_at timestamptz NOT NULL,
    CHECK (type_key <> '')
);
