-- The claim no longer walks the hosts in name order.
DROP INDEX CONCURRENTLY IF EXISTS idx_webhook_deliveries_claim_host;
