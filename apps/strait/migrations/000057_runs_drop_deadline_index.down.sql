-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_deadline ON runs (deadline_at)
    WHERE deadline_at IS NOT NULL AND state IN ('queued', 'running', 'waiting', 'paused');
