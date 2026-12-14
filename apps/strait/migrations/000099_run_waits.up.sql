-- run_waits has one row for each wait of a run: for an event, for the end of a child run, or for a
-- time. It was event_triggers. Any number of waits may name one key, so the key is no longer unique:
-- one event wakes every open wait on it.
SELECT set_config('app.platform_scope', 'on', true);

-- safety-ok: the server of this version is the only reader, and no deployed database has a wait
ALTER TABLE event_triggers RENAME TO run_waits;
ALTER INDEX event_triggers_pkey RENAME TO run_waits_pkey;
ALTER INDEX idx_event_triggers_job_run RENAME TO idx_run_waits_job_run;
ALTER INDEX idx_event_triggers_job_run_waiting RENAME TO idx_run_waits_job_run_waiting;
ALTER INDEX idx_event_triggers_project RENAME TO idx_run_waits_project;
ALTER INDEX idx_event_triggers_project_env_status RENAME TO idx_run_waits_project_env_status;
ALTER INDEX idx_event_triggers_reconcile RENAME TO idx_run_waits_reconcile;
ALTER INDEX idx_event_triggers_status_expires RENAME TO idx_run_waits_status_expires;
ALTER INDEX idx_event_triggers_step_run RENAME TO idx_run_waits_step_run;
ALTER INDEX idx_event_triggers_pipeline_run RENAME TO idx_run_waits_pipeline_run;

-- safety-ok: no deployed database has a wait, so the locks hold nothing up
DROP INDEX idx_event_triggers_project_event_key_unique, idx_event_triggers_event_key_prefix;

-- The run that waits, whichever kind it is. matched_event_id is the stored event that ended the wait.
-- safety-ok: no deployed database has a wait, so rewriting the table takes no time
ALTER TABLE run_waits ADD COLUMN run_id uuid GENERATED ALWAYS AS (COALESCE(job_run_id, pipeline_run_id)) STORED;
ALTER TABLE run_waits ADD COLUMN matched_event_id uuid;
-- safety-ok: no deployed database has a wait, so the check reads nothing
ALTER TABLE run_waits ADD CONSTRAINT run_waits_status_check
    CHECK (status IN ('waiting', 'received', 'timed_out', 'canceled'));

-- A run uses one event once. The lock of its row is the first guard, and this is the second.
-- tenant-index: run-scan
-- safety-ok: no deployed database has a wait, so the build takes no time
CREATE UNIQUE INDEX idx_run_waits_run_event ON run_waits (run_id, matched_event_id) WHERE matched_event_id IS NOT NULL;
-- The open waits an event on a key wakes, in the order its delivery walks them, and those a prefix names.
-- safety-ok: no deployed database has a wait, so the build takes no time
CREATE INDEX idx_run_waits_open_key ON run_waits (project_id, event_key text_pattern_ops, id)
    WHERE status = 'waiting' AND trigger_type = 'event';
-- safety-ok: no deployed database has a wait, so the build takes no time
CREATE INDEX idx_run_waits_project_key ON run_waits (project_id, event_key, requested_at DESC);

-- An event with a key is for the waits on that key: those open now, and those that a run created
-- before the event opens later. It may come from a source, or straight from a caller or a step.
--
-- What its sender may reach is stored with it, because the waits are found after the sender has its
-- answer: one environment unless any_environment, and the runs of jobs, of pipelines, or both.
-- delivered_at is when every wait open on the key had been looked at. delivery_cursor is the last one
-- looked at until then.
ALTER TABLE events ALTER COLUMN source_id DROP NOT NULL;
ALTER TABLE events ADD COLUMN event_key text;
ALTER TABLE events ADD COLUMN environment_id uuid;
ALTER TABLE events ADD COLUMN any_environment boolean DEFAULT false NOT NULL;
ALTER TABLE events ADD COLUMN reaches_jobs boolean DEFAULT false NOT NULL;
ALTER TABLE events ADD COLUMN reaches_pipelines boolean DEFAULT false NOT NULL;
ALTER TABLE events ADD COLUMN sent_by text DEFAULT ''::text NOT NULL;
ALTER TABLE events ADD COLUMN delivered_at timestamp with time zone;
ALTER TABLE events ADD COLUMN delivery_cursor text DEFAULT ''::text NOT NULL;
-- safety-ok: no deployed database has an event, so the build takes no time
CREATE INDEX idx_events_key ON events (project_id, event_key, received_at, id) WHERE event_key IS NOT NULL;

CREATE OR REPLACE FUNCTION end_awaited_child(parent uuid, wait_key text) RETURNS SETOF runs
    LANGUAGE plpgsql
    ROWS 1
    AS $$
DECLARE
    parent_state text;
    open_children integer;
BEGIN
    PERFORM 1 FROM run_child_waits WHERE run_id = parent FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT state INTO parent_state FROM runs
    WHERE id = parent AND kind <> 'pipeline' FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE run_waits SET status = 'canceled', error = 'child run finished'
    WHERE job_run_id IS NOT DISTINCT FROM parent AND status = 'waiting' AND event_key = wait_key;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE run_child_waits SET remaining_children = remaining_children - 1
    WHERE run_id = parent RETURNING remaining_children INTO open_children;
    IF open_children > 0 OR parent_state <> 'waiting' THEN
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM run_waits
               WHERE job_run_id BETWEEN parent AND parent AND status = 'waiting'
                 AND NOT starts_with(event_key, 'spawn-await:')) THEN
        RETURN;
    END IF;
    -- A run that is queued again has stopped waiting for the children it spawned.
    UPDATE run_waits SET status = 'canceled', error = 'job run resumed'
    WHERE job_run_id BETWEEN parent AND parent AND status = 'waiting';
    RETURN QUERY
    UPDATE runs r SET
        state = 'queued', failure_reason = NULL, ready_generation = r.ready_generation + 1,
        queued_at = now(), started_at = NULL, finished_at = NULL, next_retry_at = NULL
    WHERE r.id = parent
    RETURNING r.*;
END
$$;
