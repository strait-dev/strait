-- The event waits of the workflow runs of a project, newest first, for the list of waits.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_run_waits_event
    ON workflow_run_waits (project_id, opened_at DESC) WHERE kind = 'event';
