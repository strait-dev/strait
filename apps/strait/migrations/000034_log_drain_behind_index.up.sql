-- The drains with fed runs they have not received, longest unserved first.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_log_drain_cursors_behind
    ON log_drain_cursors (last_attempt_at NULLS FIRST, drain_id)
    WHERE fed_seq > last_seq;
