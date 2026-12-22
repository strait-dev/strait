-- It differs from idx_webhook_deliveries_pending_claim only in the pending deliveries with no
-- next_retry_at. No read looks for those by time: the counts of pending deliveries go by
-- idx_webhook_deliveries_status, and the reads of due ones name next_retry_at.
DROP INDEX CONCURRENTLY IF EXISTS idx_webhook_deliveries_queue;
