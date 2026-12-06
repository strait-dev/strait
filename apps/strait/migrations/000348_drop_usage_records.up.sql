-- usage_daily is the only per-project usage table. The rows usage_records holds move over
-- first, then the table is dropped.
--   runs_count            -> runs
--   compute_cost_microusd -> compute_cost
--   usage_cost_microusd   -> token_cost
-- usage_tokens_total has no meter and is not carried over. Amounts add to any row
-- usage_daily already has for the same project, day, and meter, so running this after
-- the new server has written a few rows loses nothing.
INSERT INTO usage_daily (project_id, day, meter, amount)
SELECT project_id, period_date, m.meter, SUM(m.amount)
FROM usage_records ur
CROSS JOIN LATERAL (VALUES
    ('runs', ur.runs_count),
    ('compute_cost', ur.compute_cost_microusd),
    ('token_cost', ur.usage_cost_microusd)
) AS m(meter, amount)
WHERE m.amount > 0
GROUP BY project_id, period_date, m.meter
ON CONFLICT (project_id, day, meter)
DO UPDATE SET amount = usage_daily.amount + EXCLUDED.amount, updated_at = NOW();

DROP TABLE IF EXISTS usage_records;
