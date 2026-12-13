-- The webhook delivery claim walks the endpoint hosts that have pending rows and reads the head
-- of each, so one host's backlog never hides another's. The expression is the one the claim uses.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_webhook_deliveries_claim_host
    ON webhook_deliveries (
        (lower(COALESCE(substring(webhook_url FROM '^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?([^/?#]*)'), ''))),
        next_retry_at,
        created_at
    )
    WHERE status = 'pending' AND next_retry_at IS NOT NULL;
