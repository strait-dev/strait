-- The runs held on job dependencies, oldest first, for the sweep that releases them.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_held
    ON runs (created_at, id)
    WHERE state = 'waiting' AND next_retry_at IS NULL AND started_at IS NULL;
