-- The runs a schedule started, newest first. A run that nobody scheduled is not in it.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_schedule
    ON runs (project_id, schedule_id, created_at DESC) WHERE schedule_id IS NOT NULL;
