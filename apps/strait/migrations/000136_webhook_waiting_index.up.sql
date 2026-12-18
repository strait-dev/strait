-- The deliveries of a project that wait for a person, oldest first.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_webhook_deliveries_waiting
    ON webhook_deliveries (project_id, created_at) WHERE waiting_for IS NOT NULL;
