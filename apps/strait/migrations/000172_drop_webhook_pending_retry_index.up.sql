-- An exact copy of idx_webhook_deliveries_pending, which idx_webhook_deliveries_pending_claim replaces.
DROP INDEX CONCURRENTLY IF EXISTS idx_webhook_deliveries_pending_retry;
