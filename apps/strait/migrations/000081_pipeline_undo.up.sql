-- The undo of a pipeline run is state of its own beside a status that never moves again:
--   undo_state         NULL without an undo, then running, then done or failed.
--   failure_reason     why the run failed: job_error for a step that failed, system_error for a run
--                      that Strait ended.
--   undo_on_failure    copied from the pipeline version when the run is created, so ending a run
--                      reads nothing to learn it.
--   waits_for_undo_of  the run whose undo has to end before this retry of it starts. The run is
--                      held while started_at is NULL.
ALTER TABLE pipelines ADD COLUMN undo_on_failure boolean DEFAULT false NOT NULL;
ALTER TABLE pipeline_versions ADD COLUMN undo_on_failure boolean DEFAULT false NOT NULL;

ALTER TABLE pipeline_runs
    ADD COLUMN undo_state text,
    ADD COLUMN failure_reason text,
    ADD COLUMN undo_on_failure boolean DEFAULT false NOT NULL,
    ADD COLUMN waits_for_undo_of uuid;

-- An undo that was under way is taken up by its timer, which finds the undo steps it already has.
UPDATE pipeline_runs SET status = 'running' WHERE status = 'pending';
UPDATE pipeline_runs
SET undo_state = CASE status WHEN 'compensating' THEN 'running' WHEN 'compensated' THEN 'done' ELSE 'failed' END,
    status = 'failed'
WHERE status IN ('compensating', 'compensated', 'compensation_failed');
UPDATE pipeline_runs SET failure_reason = 'job_error' WHERE status = 'failed';
INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
SELECT 'undo', id::text, project_id, environment_id, now() FROM pipeline_runs WHERE undo_state = 'running'
ON CONFLICT (kind, subject_id) DO NOTHING;

ALTER TABLE pipeline_runs ALTER COLUMN status SET DEFAULT 'running';
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_undo_state_check
        CHECK (undo_state IS NULL OR undo_state IN ('running', 'done', 'failed')) NOT VALID,
    ADD CONSTRAINT pipeline_runs_status_check
        CHECK (status IN ('running', 'paused', 'completed', 'failed', 'timed_out', 'canceled')) NOT VALID,
    ADD CONSTRAINT pipeline_runs_failure_reason_check
        CHECK (failure_reason IS NULL OR failure_reason IN ('job_error', 'system_error', 'crash', 'non_retryable', 'unreachable', 'code_changed')) NOT VALID,
    ADD CONSTRAINT pipeline_runs_undo_of_final_run_check
        CHECK (undo_state IS NULL OR status IN ('failed', 'timed_out', 'canceled')) NOT VALID;

-- The runs an ended undo lets go, found by the transaction that ends it.
-- safety-ok: no deployed database has a pipeline run
CREATE INDEX idx_pipeline_runs_waits_for_undo ON pipeline_runs (project_id, waits_for_undo_of)
    WHERE waits_for_undo_of IS NOT NULL AND started_at IS NULL;

-- A step of a pipeline run is undone once, and the end of an undo job finds its step.
-- safety-ok: no deployed database has an undo step
CREATE UNIQUE INDEX idx_compensation_runs_run_step ON compensation_runs (pipeline_run_id, step_ref);
-- safety-ok: no deployed database has an undo step
CREATE INDEX idx_compensation_runs_job_run ON compensation_runs (job_run_id) WHERE job_run_id IS NOT NULL;

CREATE OR REPLACE FUNCTION capture_pipeline_run()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, 'pipeline_run.state_changed', 'pipeline_run', n.id::text,
               jsonb_build_object(
                   'pipeline_run_id', n.id, 'pipeline_id', n.pipeline_id, 'project_id', n.project_id,
                   'state', n.status, 'from', o.status, 'triggered_by', n.triggered_by,
                   'undo_state', n.undo_state, 'failure_reason', n.failure_reason,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status
        UNION ALL
        SELECT n.project_id, 'pipeline_run.undo_changed', 'pipeline_run', n.id::text,
               jsonb_build_object(
                   'pipeline_run_id', n.id, 'pipeline_id', n.pipeline_id, 'project_id', n.project_id,
                   'state', n.status, 'undo_state', n.undo_state, 'failure_reason', n.failure_reason,
                   'triggered_by', n.triggered_by,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.undo_state IS DISTINCT FROM o.undo_state;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id,
               CASE TG_OP WHEN 'INSERT' THEN 'pipeline_run.created' ELSE 'pipeline_run.deleted' END,
               'pipeline_run', n.id::text,
               jsonb_build_object(
                   'pipeline_run_id', n.id, 'pipeline_id', n.pipeline_id, 'project_id', n.project_id,
                   'state', n.status, 'triggered_by', n.triggered_by,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$function$;
