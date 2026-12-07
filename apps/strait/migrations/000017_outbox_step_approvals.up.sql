-- An approval request and its decision are announced in the transaction that
-- writes them, so the analytics rows the relay builds from them survive a crash
-- and cover every writer. An approval has no project column: it is its workflow
-- run's.
CREATE FUNCTION capture_workflow_step_approval() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'workflow_step_approval.state_changed', 'workflow_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'workflow_run_id', n.workflow_run_id,
                   'step_run_id', n.workflow_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        LEFT JOIN workflow_runs w ON w.id = n.workflow_run_id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'workflow_step_approval.created', 'workflow_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'workflow_run_id', n.workflow_run_id,
                   'step_run_id', n.workflow_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        LEFT JOIN workflow_runs w ON w.id = n.workflow_run_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER event_capture_insert AFTER INSERT ON workflow_step_approvals
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_step_approval();
CREATE TRIGGER event_capture_update AFTER UPDATE ON workflow_step_approvals
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_step_approval();
