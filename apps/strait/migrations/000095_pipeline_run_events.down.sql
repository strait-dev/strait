ALTER TABLE webhook_deliveries ADD COLUMN pipeline_run_id uuid;

CREATE OR REPLACE FUNCTION capture_pipeline_run()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
DECLARE
    r runs := CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
BEGIN
    IF TG_OP <> 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        VALUES (r.project_id,
                CASE TG_OP WHEN 'INSERT' THEN 'pipeline_run.created' ELSE 'pipeline_run.deleted' END,
                'pipeline_run', r.id::text,
                jsonb_build_object(
                    'pipeline_run_id', r.id, 'pipeline_id', r.definition_id, 'project_id', r.project_id,
                    'state', r.state, 'triggered_by', r.triggered_by,
                    'created_at', r.created_at, 'started_at', r.started_at, 'finished_at', r.finished_at));
        RETURN NULL;
    END IF;
    IF NEW.state IS DISTINCT FROM OLD.state THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        VALUES (r.project_id, 'pipeline_run.state_changed', 'pipeline_run', r.id::text,
                jsonb_build_object(
                    'pipeline_run_id', r.id, 'pipeline_id', r.definition_id, 'project_id', r.project_id,
                    'state', r.state, 'from', OLD.state, 'triggered_by', r.triggered_by,
                    'undo_state', r.undo_state, 'failure_reason', r.failure_reason,
                    'created_at', r.created_at, 'started_at', r.started_at, 'finished_at', r.finished_at));
    END IF;
    IF NEW.undo_state IS DISTINCT FROM OLD.undo_state THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        VALUES (r.project_id, 'pipeline_run.undo_changed', 'pipeline_run', r.id::text,
                jsonb_build_object(
                    'pipeline_run_id', r.id, 'pipeline_id', r.definition_id, 'project_id', r.project_id,
                    'state', r.state, 'undo_state', r.undo_state, 'failure_reason', r.failure_reason,
                    'triggered_by', r.triggered_by,
                    'created_at', r.created_at, 'started_at', r.started_at, 'finished_at', r.finished_at));
    END IF;
    RETURN NULL;
END;
$function$;

CREATE TRIGGER trg_runs_pipeline_insert_capture AFTER INSERT ON runs
    FOR EACH ROW WHEN (NEW.kind = 'pipeline') EXECUTE FUNCTION capture_pipeline_run();
CREATE TRIGGER trg_runs_pipeline_update_capture AFTER UPDATE ON runs
    FOR EACH ROW WHEN (NEW.kind = 'pipeline' AND (NEW.state <> OLD.state OR NEW.undo_state IS DISTINCT FROM OLD.undo_state))
    EXECUTE FUNCTION capture_pipeline_run();
CREATE TRIGGER trg_runs_pipeline_delete_capture AFTER DELETE ON runs
    FOR EACH ROW WHEN (OLD.kind = 'pipeline') EXECUTE FUNCTION capture_pipeline_run();
