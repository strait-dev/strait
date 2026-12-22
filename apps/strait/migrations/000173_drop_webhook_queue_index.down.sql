-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_webhook_deliveries_queue
    ON webhook_deliveries (next_retry_at) WHERE status = 'pending';
