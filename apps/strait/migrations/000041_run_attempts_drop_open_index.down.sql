CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_run_attempts_open ON run_attempts (run_id) WHERE outcome IS NULL;
