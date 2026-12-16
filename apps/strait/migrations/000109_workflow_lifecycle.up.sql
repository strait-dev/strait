-- Pause, resume and the cleanup run of code-first workflow runs.

-- The cleanup run of a workflow run that ended with registered cleanups (step.defer). One for each parent: the
-- move that ends the parent creates it, and the primary key refuses a second one.
CREATE TABLE workflow_cleanups (
    parent_run_id uuid NOT NULL,
    cleanup_run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflow_cleanups_pkey PRIMARY KEY (parent_run_id),
    CONSTRAINT workflow_cleanups_cleanup_run_id_key UNIQUE (cleanup_run_id)
);

ALTER TABLE workflow_cleanups ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_cleanups FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_cleanups USING (((project_id = rls_project_id()) OR rls_platform()));

-- A workflow run a person paused while it waited. A resume sends it back to waiting only when no wait of the run
-- resolved meanwhile and nothing moved the run since the pause (its claim number is still the one of the pause);
-- in any other case it is queued, and its next call finds what changed.
CREATE TABLE workflow_run_pauses (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    ready_generation bigint NOT NULL,
    waits_resolved integer NOT NULL,
    paused_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflow_run_pauses_pkey PRIMARY KEY (run_id)
);

ALTER TABLE workflow_run_pauses ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_run_pauses FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_run_pauses USING (((project_id = rls_project_id()) OR rls_platform()));

-- The end of a workflow run creates its cleanup run in the same transaction, whoever ends it: the last call, a
-- cancel, the deadline, the lease sweep or the start window (specs/workflowcleanup, rule 1). A trigger and not each
-- writer: every one of those statements is a move of runs, and none can forget it.
--
-- The cleanup run is scheduled, due when the lease of the parent's open attempt ends, so it never starts beside a
-- call that may still run customer code (rule 2). The attempt was closed by the same statement, which does not
-- change its heartbeat or its lease. A run that ends from any other state had no call, and its cleanup is due now.
-- It runs the code version of its parent with the parent's input, and has a deadline of its own (WFL-Q19).
-- A run that ends with code_changed gets none (WFL-Q20), and a cleanup run registers no cleanup of its own.
CREATE FUNCTION workflow_run_cleanup() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    due timestamp with time zone := now();
    lease_end timestamp with time zone;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM workflow_run_steps s WHERE s.run_id = NEW.id AND s.kind = 'defer' AND s.state = 'completed'
    ) THEN
        RETURN NULL;
    END IF;
    IF OLD.state = 'running' THEN
        SELECT a.heartbeat_at + a.lease_duration INTO lease_end
        FROM run_attempts a WHERE a.run_id = NEW.id AND a.attempt_number = OLD.attempt;
        due := GREATEST(due, COALESCE(lease_end, due));
    END IF;
    WITH cleanup AS (
        INSERT INTO runs (project_id, environment_id, kind, definition_id, version_id, job_version, state, attempt,
            max_attempts, queue_name, priority, dispatch_mode, payload, payload_ref, lineage_depth, triggered_by,
            scheduled_at, deadline_at)
        VALUES (NEW.project_id, NEW.environment_id, 'workflow', NEW.definition_id, NEW.version_id, NEW.job_version,
            'scheduled', 1, NEW.max_attempts, NEW.queue_name, NEW.priority, NEW.dispatch_mode, NEW.payload,
            NEW.payload_ref, NEW.lineage_depth, 'cleanup', due, due + interval '5 minutes')
        RETURNING id, project_id, environment_id, deadline_at
    ),
    linked AS (
        INSERT INTO workflow_cleanups (parent_run_id, cleanup_run_id, project_id, environment_id)
        SELECT NEW.id, c.id, c.project_id, c.environment_id FROM cleanup c
    )
    INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
    SELECT 'run_deadline', c.id::text, c.project_id, c.environment_id, c.deadline_at FROM cleanup c
    ON CONFLICT (kind, subject_id) DO NOTHING;
    RETURN NULL;
END;
$$;

-- The condition is checked for each row a statement updates, before anything is queued, so a move of a job run
-- costs one comparison.
CREATE TRIGGER workflow_run_cleanup AFTER UPDATE OF state ON runs
    FOR EACH ROW
    WHEN (NEW.kind = 'workflow'
        AND OLD.state IN ('scheduled', 'queued', 'running', 'waiting', 'paused')
        AND NEW.state IN ('completed', 'failed', 'dead_letter', 'canceled', 'timed_out', 'expired')
        AND NEW.failure_reason IS DISTINCT FROM 'code_changed'
        AND NEW.triggered_by IS DISTINCT FROM 'cleanup')
    EXECUTE FUNCTION workflow_run_cleanup();
