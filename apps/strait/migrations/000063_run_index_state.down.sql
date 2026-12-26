DROP INDEX idx_runs_project_state;
DROP INDEX idx_runs_live;
DROP INDEX idx_runs_finished;
DROP INDEX idx_runs_dead_letter;
DROP INDEX idx_runs_due;
DROP INDEX idx_runs_wake_due;
DROP INDEX idx_runs_expires;
DROP INDEX idx_runs_held;

DROP STATISTICS stats_runs_state;
ALTER TABLE runs DROP COLUMN index_state;
ALTER TABLE runs SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

CREATE INDEX idx_runs_project_state ON runs (project_id, state, created_at DESC);

-- tenant-index: queue-scan
CREATE INDEX idx_runs_live ON runs (state, definition_id)
    WHERE state IN ('scheduled', 'queued', 'running', 'waiting', 'paused');

CREATE INDEX idx_runs_finished ON runs (project_id, finished_at)
    WHERE state IN ('completed', 'failed', 'timed_out', 'expired', 'canceled', 'dead_letter');

CREATE INDEX idx_runs_dead_letter ON runs (project_id, definition_id)
    WHERE state = 'dead_letter' AND visible_until IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_runs_due ON runs (scheduled_at) WHERE state = 'scheduled';

-- tenant-index: queue-scan
CREATE INDEX idx_runs_wake_due ON runs (state, next_retry_at)
    WHERE next_retry_at IS NOT NULL AND state IN ('queued', 'waiting');

-- tenant-index: queue-scan
CREATE INDEX idx_runs_expires ON runs (expires_at)
    WHERE expires_at IS NOT NULL AND state IN ('scheduled', 'queued');

-- tenant-index: queue-scan
CREATE INDEX idx_runs_held ON runs (created_at, id)
    WHERE state = 'waiting' AND next_retry_at IS NULL AND started_at IS NULL;
