-- The webhook delivery claim walks a bounded number of endpoint hosts from a random point. Ordering
-- the hosts by a hash makes every host equally likely to be reached. The expression is the one
-- webhook_claim_candidates uses: the authority of the URL without its user information, in
-- lowercase, and empty for a value with no scheme. It is built from split_part because a regular
-- expression costs 35 times more, on every row a claim reads and every row written.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_webhook_deliveries_claim_walk
    ON webhook_deliveries (
        (hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0)),
        (lower(split_part(split_part(split_part(split_part(split_part(webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1))),
        next_retry_at,
        created_at
    )
    WHERE status = 'pending' AND next_retry_at IS NOT NULL;
