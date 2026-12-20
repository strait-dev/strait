-- The waits on one event key, the ended ones among them. idx_workflow_run_waits_open_key has only the open ones.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_run_waits_event_key
    ON workflow_run_waits (project_id, event_key, opened_at DESC) WHERE kind = 'event';
