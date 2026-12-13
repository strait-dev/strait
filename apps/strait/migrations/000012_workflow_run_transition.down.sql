-- Restore the workflow run capture function of 000011_events_outbox.
CREATE OR REPLACE FUNCTION capture_workflow_run() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, 'workflow_run.state_changed', 'workflow_run', n.id::text,
               jsonb_build_object(
                   'workflow_run_id', n.id, 'workflow_id', n.workflow_id, 'project_id', n.project_id,
                   'state', n.status, 'created_at', n.created_at,
                   'started_at', n.started_at, 'finished_at', n.finished_at)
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
                   'state', n.status, 'created_at', n.created_at,
                   'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$$;
