-- The waits that one event ended, for the read of the event.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_run_waits_matched_event
    ON workflow_run_waits (project_id, matched_event_id) WHERE matched_event_id IS NOT NULL;
