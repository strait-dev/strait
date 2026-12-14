-- The pipeline runs that are not over, oldest first, for the sweeps. It names created_at and not
-- started_at: a claim writes started_at, and while any index names that column no claim is a HOT update.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_pipeline_open
    ON runs (index_state, created_at)
    WHERE index_state IN ('pipeline_running', 'pipeline_paused');
