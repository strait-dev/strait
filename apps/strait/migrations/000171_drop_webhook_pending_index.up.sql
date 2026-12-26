-- idx_webhook_deliveries_pending_claim has the same predicate and the same first column, so it
-- answers every read this one did: the oldest pending delivery, the due ones in order, and the
-- stuck ones. Each delivery wrote an entry in both, on its insert and on every retry.
DROP INDEX CONCURRENTLY IF EXISTS idx_webhook_deliveries_pending;
