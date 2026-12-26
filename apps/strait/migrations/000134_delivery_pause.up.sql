-- The global pause of deliveries. An operator stops everything Strait sends to customers on its own,
-- and lifts it later. The table has one row while deliveries are paused and none otherwise. It holds
-- no tenant data, and only an internal secret route writes it.
CREATE TABLE delivery_pause (
    only_row boolean DEFAULT true NOT NULL,
    paused_at timestamp with time zone DEFAULT now() NOT NULL,
    paused_by text NOT NULL,
    reason text NOT NULL,
    CONSTRAINT delivery_pause_pkey PRIMARY KEY (only_row),
    CONSTRAINT delivery_pause_only_row_check CHECK (only_row)
);

-- Whether deliveries are paused. Every claim of deliveries asks this in its own statement, so a
-- delivery that waits is not claimed and uses no attempt (specs/webhooks).
CREATE FUNCTION deliveries_paused() RETURNS boolean
    LANGUAGE sql STABLE
    RETURN EXISTS (SELECT 1 FROM delivery_pause);

-- As before, and it takes nothing while deliveries are paused. The check is a statement of its own
-- in front of the query, so the plan of the query stays what it was.
CREATE OR REPLACE FUNCTION webhook_claim_candidates(
    p_limit int, p_reserved int, p_per_host int, p_hosts text[], p_held int[], p_start bigint)
    RETURNS TABLE (id uuid, host text, walked boolean)
    LANGUAGE plpgsql STABLE ROWS 100
    SET enable_sort = off
    SET plan_cache_mode = force_generic_plan
    AS $$
#variable_conflict use_column
BEGIN
    IF deliveries_paused() THEN
        RETURN;
    END IF;
    RETURN QUERY
    WITH RECURSIVE busy AS (
        SELECT b.host, b.held FROM unnest(p_hosts, p_held) AS b(host, held)
    ),
    oldest AS MATERIALIZED (
        SELECT wd.id, lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)) AS host,
               wd.next_retry_at, wd.created_at
        FROM webhook_deliveries wd
        WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL AND wd.next_retry_at <= NOW()
          AND (wd.claim_token IS NULL OR wd.lease_expires_at IS NULL OR wd.lease_expires_at <= NOW())
        ORDER BY wd.next_retry_at, wd.created_at
        LIMIT GREATEST(4 * p_limit, 200)
    ),
    spread AS (
        SELECT o.host, count(*) AS waiting, COALESCE(max(b.held), 0) AS held
        FROM oldest o
        LEFT JOIN busy b ON b.host = o.host
        GROUP BY o.host
    ),
    -- Whether to walk: the window is full, so rows past it exist, and it cannot fill the claim.
    short AS (
        SELECT sum(waiting) >= GREATEST(4 * p_limit, 200)
               AND (sum(LEAST(waiting, GREATEST(p_per_host - held, 0))) < p_limit
                    OR count(*) FILTER (WHERE held = 0) < LEAST(p_reserved, p_limit)) AS walk
        FROM spread
    ),
    walk(hash, host, first_hash, first_host, steps) AS (
        SELECT f.hash, f.host, f.hash, f.host, 1
        FROM short
        CROSS JOIN LATERAL (
            (SELECT hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0) AS hash,
                    lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)) AS host
             FROM webhook_deliveries wd
             WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL
              AND hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0) >= p_start
             ORDER BY 1, 2
             LIMIT 1)
            UNION ALL
            (SELECT hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0) AS hash,
                    lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)) AS host
             FROM webhook_deliveries wd
             WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL
             ORDER BY 1, 2
             LIMIT 1)
            LIMIT 1
        ) f
        WHERE short.walk
        UNION ALL
        SELECT n.hash, n.host, walk.first_hash, walk.first_host, walk.steps + 1
        FROM walk
        CROSS JOIN LATERAL (
            (SELECT hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0) AS hash,
                    lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)) AS host
             FROM webhook_deliveries wd
             WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL
              AND (hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0),
                   lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1))) > (walk.hash, walk.host)
             ORDER BY 1, 2
             LIMIT 1)
            UNION ALL
            (SELECT hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0) AS hash,
                    lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)) AS host
             FROM webhook_deliveries wd
             WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL
             ORDER BY 1, 2
             LIMIT 1)
            LIMIT 1
        ) n
        WHERE walk.steps < GREATEST(2 * p_limit, 100)
          AND (n.hash, n.host) <> (walk.first_hash, walk.first_host)
    ),
    heads AS (
        SELECT head.id, walk.host, head.next_retry_at, head.created_at
        FROM walk
        LEFT JOIN busy b ON b.host = walk.host
        CROSS JOIN LATERAL (
            SELECT wd.id, wd.next_retry_at, wd.created_at
            FROM webhook_deliveries wd
            WHERE wd.status = 'pending' AND wd.next_retry_at IS NOT NULL AND wd.next_retry_at <= NOW()
          AND (wd.claim_token IS NULL OR wd.lease_expires_at IS NULL OR wd.lease_expires_at <= NOW())
              AND hashtextextended(lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)), 0) = walk.hash
              AND lower(split_part(split_part(split_part(split_part(split_part(wd.webhook_url, '://', 2), '/', 1), '?', 1), '#', 1), '@', -1)) = walk.host
            ORDER BY wd.next_retry_at, wd.created_at
            LIMIT GREATEST(p_per_host - COALESCE(b.held, 0), 0)
        ) head
    ),
    ranked AS (
        SELECT c.id, c.host, c.next_retry_at, c.created_at, c.walked, COALESCE(b.held, 0) AS held,
               row_number() OVER (PARTITION BY c.host ORDER BY c.next_retry_at, c.created_at, c.id) AS place
        FROM (
            SELECT o.id, o.host, o.next_retry_at, o.created_at, false AS walked FROM oldest o
            UNION ALL
            SELECT h.id, h.host, h.next_retry_at, h.created_at, true FROM heads h
            WHERE NOT EXISTS (SELECT 1 FROM oldest o WHERE o.id = h.id)
        ) c
        LEFT JOIN busy b ON b.host = c.host
    ),
    eligible AS (
        SELECT * FROM ranked r WHERE r.held + r.place <= p_per_host
    ),
    shared AS (
        SELECT e.id, e.host, e.walked FROM eligible e
        ORDER BY e.next_retry_at, e.created_at, e.id
        LIMIT GREATEST(p_limit - p_reserved, 0)
    ),
    kept AS (
        SELECT e.id, e.host, e.walked FROM eligible e
        WHERE e.held = 0 AND e.place = 1
          AND NOT EXISTS (SELECT 1 FROM shared s WHERE s.host = e.host)
        ORDER BY e.next_retry_at, e.created_at, e.id
        LIMIT LEAST(GREATEST(p_reserved, 0), p_limit)
    )
    SELECT s.id, s.host, s.walked FROM shared s
    UNION ALL
    SELECT k.id, k.host, k.walked FROM kept k;
END
$$;
