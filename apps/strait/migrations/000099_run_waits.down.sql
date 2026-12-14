SELECT set_config('app.platform_scope', 'on', true);
DELETE FROM timers WHERE kind IN ('event_delivery', 'event_match');

DROP INDEX idx_events_key;
DELETE FROM events WHERE source_id IS NULL;
ALTER TABLE events
    DROP COLUMN delivery_cursor, DROP COLUMN delivered_at, DROP COLUMN sent_by, DROP COLUMN reaches_pipelines,
    DROP COLUMN reaches_jobs, DROP COLUMN any_environment, DROP COLUMN environment_id, DROP COLUMN event_key,
    ALTER COLUMN source_id SET NOT NULL;

DROP INDEX idx_run_waits_project_key, idx_run_waits_open_key, idx_run_waits_run_event;
ALTER TABLE run_waits DROP CONSTRAINT run_waits_status_check, DROP COLUMN matched_event_id, DROP COLUMN run_id;
ALTER INDEX idx_run_waits_pipeline_run RENAME TO idx_event_triggers_pipeline_run;
ALTER INDEX idx_run_waits_step_run RENAME TO idx_event_triggers_step_run;
ALTER INDEX idx_run_waits_status_expires RENAME TO idx_event_triggers_status_expires;
ALTER INDEX idx_run_waits_reconcile RENAME TO idx_event_triggers_reconcile;
ALTER INDEX idx_run_waits_project_env_status RENAME TO idx_event_triggers_project_env_status;
ALTER INDEX idx_run_waits_project RENAME TO idx_event_triggers_project;
ALTER INDEX idx_run_waits_job_run_waiting RENAME TO idx_event_triggers_job_run_waiting;
ALTER INDEX idx_run_waits_job_run RENAME TO idx_event_triggers_job_run;
ALTER INDEX run_waits_pkey RENAME TO event_triggers_pkey;
ALTER TABLE run_waits RENAME TO event_triggers;
-- Two waits on one key cannot both go back, and the one that waits is the one that is needed.
DELETE FROM event_triggers t USING event_triggers o
WHERE o.project_id = t.project_id AND o.event_key = t.event_key AND o.id <> t.id
  AND (o.status = 'waiting', o.requested_at, o.id) > (t.status = 'waiting', t.requested_at, t.id);
CREATE UNIQUE INDEX idx_event_triggers_project_event_key_unique ON event_triggers USING btree (project_id, event_key);
CREATE INDEX idx_event_triggers_event_key_prefix ON event_triggers USING btree (event_key text_pattern_ops);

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
    UPDATE event_triggers SET status = 'canceled', error = 'child run finished'
    WHERE job_run_id IS NOT DISTINCT FROM parent AND status = 'waiting' AND event_key = wait_key;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE run_child_waits SET remaining_children = remaining_children - 1
    WHERE run_id = parent RETURNING remaining_children INTO open_children;
    IF open_children > 0 OR parent_state <> 'waiting' THEN
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM event_triggers
               WHERE job_run_id BETWEEN parent AND parent AND status = 'waiting'
                 AND NOT starts_with(event_key, 'spawn-await:')) THEN
        RETURN;
    END IF;
    -- A run that is queued again has stopped waiting for the children it spawned.
    UPDATE event_triggers SET status = 'canceled', error = 'job run resumed'
    WHERE job_run_id BETWEEN parent AND parent AND status = 'waiting';
    RETURN QUERY
    UPDATE runs r SET
        state = 'queued', failure_reason = NULL, ready_generation = r.ready_generation + 1,
        queued_at = now(), started_at = NULL, finished_at = NULL, next_retry_at = NULL
    WHERE r.id = parent
    RETURNING r.*;
END
$$;
