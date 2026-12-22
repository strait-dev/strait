-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_webhook_deliveries_pending_retry
    ON webhook_deliveries (next_retry_at) WHERE status = 'pending' AND next_retry_at IS NOT NULL;
