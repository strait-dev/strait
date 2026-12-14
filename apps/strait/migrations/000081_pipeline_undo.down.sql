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
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status;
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

DROP INDEX idx_compensation_runs_job_run;
DROP INDEX idx_compensation_runs_run_step;
DROP INDEX idx_pipeline_runs_waits_for_undo;

ALTER TABLE pipeline_runs
    DROP CONSTRAINT pipeline_runs_undo_of_final_run_check,
    DROP CONSTRAINT pipeline_runs_failure_reason_check,
    DROP CONSTRAINT pipeline_runs_status_check,
    DROP CONSTRAINT pipeline_runs_undo_state_check;
DELETE FROM timers WHERE kind = 'undo';
UPDATE pipeline_runs
SET status = CASE undo_state WHEN 'running' THEN 'compensating' WHEN 'done' THEN 'compensated' ELSE 'compensation_failed' END
WHERE undo_state IS NOT NULL;
ALTER TABLE pipeline_runs ALTER COLUMN status SET DEFAULT 'pending'::text;
ALTER TABLE pipeline_runs
    DROP COLUMN waits_for_undo_of,
    DROP COLUMN undo_on_failure,
    DROP COLUMN failure_reason,
    DROP COLUMN undo_state;
ALTER TABLE pipeline_versions DROP COLUMN undo_on_failure;
ALTER TABLE pipelines DROP COLUMN undo_on_failure;
