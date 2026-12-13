-- A workflow run event says what the run left and what started it, which the
-- webhook and analytics sinks of the relay report. The triggers of
-- 000011_events_outbox call this function.
CREATE OR REPLACE FUNCTION capture_workflow_run() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, 'workflow_run.state_changed', 'workflow_run', n.id::text,
               jsonb_build_object(
                   'workflow_run_id', n.id, 'workflow_id', n.workflow_id, 'project_id', n.project_id,
                   'state', n.status, 'from', o.status, 'triggered_by', n.triggered_by,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id,
               CASE TG_OP WHEN 'INSERT' THEN 'workflow_run.created' ELSE 'workflow_run.deleted' END,
               'workflow_run', n.id::text,
               jsonb_build_object(
                   'workflow_run_id', n.id, 'workflow_id', n.workflow_id, 'project_id', n.project_id,
                   'state', n.status, 'triggered_by', n.triggered_by,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$$;
