DROP FUNCTION webhook_claim_candidates(int, int, int, text[], int[], bigint);

-- The heads the webhook delivery claim chooses from: for each endpoint host with pending rows, its
-- oldest due deliveries up to what the node may still open to it, then the oldest of those overall.
--
-- Sorting is off while it is planned. Until a burst has been analyzed, the statistics say that
-- little is pending, and the planner would read every pending row once for each host and sort it,
-- so that one claim takes seconds or never ends. Without a sort it reads each host's head from
-- idx_webhook_deliveries_claim_host, whose expression this repeats.
CREATE FUNCTION webhook_claim_candidates(p_limit int, p_per_host int, p_hosts text[], p_held int[])
    RETURNS TABLE (id uuid, host text)
    LANGUAGE sql STABLE ROWS 100
    SET enable_sort = off
    AS $$
    WITH RECURSIVE hosts(host) AS (
        (SELECT lower(COALESCE(substring(wd.webhook_url FROM '^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?([^/?#]*)'), ''))
         FROM webhook_deliveries wd
         WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL
         ORDER BY 1
         LIMIT 1)
        UNION ALL
        SELECT (SELECT lower(COALESCE(substring(wd.webhook_url FROM '^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?([^/?#]*)'), ''))
                FROM webhook_deliveries wd
                WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL
                  AND lower(COALESCE(substring(wd.webhook_url FROM '^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?([^/?#]*)'), '')) > hosts.host
                ORDER BY 1
                LIMIT 1)
        FROM hosts
        WHERE hosts.host IS NOT NULL
    )
    SELECT head.id, hosts.host
    FROM hosts
    LEFT JOIN unnest(p_hosts, p_held) AS busy(host, held) ON busy.host = hosts.host
    CROSS JOIN LATERAL (
        SELECT wd.id, wd.next_retry_at, wd.created_at
        FROM webhook_deliveries wd
        WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL AND wd.next_retry_at <= NOW()
          AND (wd.claim_token IS NULL OR wd.lease_expires_at IS NULL OR wd.lease_expires_at <= NOW())
          AND lower(COALESCE(substring(wd.webhook_url FROM '^[A-Za-z][A-Za-z0-9+.-]*://(?:[^/?#@]*@)?([^/?#]*)'), '')) = hosts.host
        ORDER BY wd.next_retry_at, wd.created_at
        LIMIT GREATEST(p_per_host - COALESCE(busy.held, 0), 0)
    ) head
    ORDER BY head.next_retry_at, head.created_at
    LIMIT p_limit
$$;
