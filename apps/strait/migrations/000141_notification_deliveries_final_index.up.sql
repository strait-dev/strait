-- Retention deletes the oldest deliveries that ended, across projects.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_notification_deliveries_final
    ON notification_deliveries (created_at)
    WHERE status IN ('delivered', 'failed');
