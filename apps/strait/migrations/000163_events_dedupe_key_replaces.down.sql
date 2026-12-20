CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_events_dedupe
    ON events (project_id, source_id, dedupe_key) WHERE dedupe_key IS NOT NULL;
