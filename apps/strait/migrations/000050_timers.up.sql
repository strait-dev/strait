-- Every time-based wait is one row here: a sleep, an event wait's timeout, an approval's timeout,
-- a run's deadline, a pipeline run's timeout, and the retry of a step transition that failed.
-- The statement that creates what waits also creates its timer. One leader deletes due rows and
-- applies their effect in the same transaction, and an effect only applies to a subject that is
-- still waiting, so a timer that fires twice changes nothing.
CREATE TABLE timers (
    kind text NOT NULL,
    -- The event trigger, approval, run, pipeline run or step run the timer is about, by kind.
    subject_id text NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    fire_at timestamp with time zone NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT timers_pkey PRIMARY KEY (kind, subject_id)
)
WITH (fillfactor='80', autovacuum_vacuum_scale_factor='0.01', autovacuum_analyze_scale_factor='0.01');

-- tenant-index: queue-scan
CREATE INDEX idx_timers_fire_at ON timers (fire_at);

ALTER TABLE timers ENABLE ROW LEVEL SECURITY;
ALTER TABLE timers FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON timers USING (((project_id = rls_project_id()) OR rls_platform()));

-- The leader looks for the next due timer every second, so only a write due within two seconds has
-- to wake it. The notice goes to the writing session, whose node notifies after the commit.
CREATE FUNCTION timers_wake() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM written WHERE fire_at <= now() + interval '2 seconds') THEN
        RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_timers';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER timers_wake_insert AFTER INSERT ON timers
    REFERENCING NEW TABLE AS written FOR EACH STATEMENT EXECUTE FUNCTION timers_wake();
CREATE TRIGGER timers_wake_update AFTER UPDATE ON timers
    REFERENCING NEW TABLE AS written FOR EACH STATEMENT EXECUTE FUNCTION timers_wake();

INSERT INTO timers (kind, subject_id, project_id, fire_at)
SELECT CASE WHEN trigger_type = 'sleep' THEN 'sleep' ELSE 'event_timeout' END, id, project_id, expires_at
FROM event_triggers
WHERE status = 'waiting';

INSERT INTO timers (kind, subject_id, project_id, fire_at)
SELECT 'approval_timeout', a.id, r.project_id, a.expires_at
FROM workflow_step_approvals a
JOIN workflow_runs r ON r.id = a.workflow_run_id
WHERE a.status = 'pending' AND a.expires_at IS NOT NULL;

INSERT INTO timers (kind, subject_id, project_id, fire_at)
SELECT 'workflow_timeout', id::text, project_id, expires_at
FROM workflow_runs
WHERE status IN ('pending', 'running', 'paused') AND expires_at IS NOT NULL;

INSERT INTO timers (kind, subject_id, project_id, fire_at)
SELECT 'run_deadline', id::text, project_id, deadline_at
FROM runs
WHERE state IN ('scheduled', 'queued', 'running', 'waiting', 'paused') AND deadline_at IS NOT NULL;
