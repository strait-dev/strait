CREATE TABLE pipeline_step_approvals (
    id text NOT NULL,
    pipeline_run_id uuid NOT NULL,
    pipeline_step_run_id uuid NOT NULL,
    approvers text[] DEFAULT '{}'::text[] NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    approved_by text,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    approved_at timestamp with time zone,
    expires_at timestamp with time zone,
    error text,
    CONSTRAINT pipeline_step_approvals_pkey PRIMARY KEY (id),
    CONSTRAINT pipeline_step_approvals_pipeline_step_run_id_key UNIQUE (pipeline_step_run_id),
    CONSTRAINT pipeline_step_approvals_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES runs (id) ON DELETE CASCADE,
    CONSTRAINT pipeline_step_approvals_pipeline_step_run_id_fkey
        FOREIGN KEY (pipeline_step_run_id) REFERENCES pipeline_step_runs (id) ON DELETE CASCADE
);
CREATE INDEX idx_pipeline_step_approvals_status_expires ON pipeline_step_approvals (status, expires_at);
-- tenant-index: queue-scan
CREATE INDEX idx_pipeline_step_approvals_run ON pipeline_step_approvals (pipeline_run_id);

CREATE OR REPLACE FUNCTION capture_pipeline_step_approval()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_approval.state_changed', 'pipeline_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'step_run_id', n.pipeline_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        LEFT JOIN runs w ON w.id = n.pipeline_run_id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_approval.created', 'pipeline_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'step_run_id', n.pipeline_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        LEFT JOIN runs w ON w.id = n.pipeline_run_id;
    END IF;
    RETURN NULL;
END;
$function$;

CREATE TRIGGER event_capture_insert AFTER INSERT ON pipeline_step_approvals
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_pipeline_step_approval();
CREATE TRIGGER event_capture_update AFTER UPDATE ON pipeline_step_approvals
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_pipeline_step_approval();
