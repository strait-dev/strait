-- Keep what the leases counted before they go.
INSERT INTO usage_daily (project_id, day, meter, amount)
SELECT l.project_id, l.day, l.meter, LEAST(SUM(s.consumed), 9223372036854775807)::bigint
FROM usage_leases l
JOIN usage_lease_stripes s ON s.lease_id = l.id
GROUP BY l.project_id, l.day, l.meter
HAVING SUM(s.consumed) > 0
ON CONFLICT (project_id, day, meter)
DO UPDATE SET amount = LEAST(usage_daily.amount::numeric + EXCLUDED.amount, 9223372036854775807)::bigint,
              updated_at = NOW();

-- safety-ok: the counts the leases held were moved to usage_daily above
DROP TABLE usage_lease_stripes;
-- safety-ok: leases are allowances, not records
DROP TABLE usage_leases;
