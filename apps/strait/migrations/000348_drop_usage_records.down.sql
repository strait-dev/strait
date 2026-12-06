-- Recreates usage_records as it was before 000348 and fills it from usage_daily. The
-- organization comes from the project row, and a project with no organization gets an
-- empty one. usage_tokens_total was not kept by the up migration and comes back as zero.
-- usage_daily is left as it is.
CREATE TABLE IF NOT EXISTS usage_records (
    id TEXT PRIMARY KEY DEFAULT gen_random_uuid()::text,
    org_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    period_date DATE NOT NULL,
    runs_count BIGINT NOT NULL DEFAULT 0,
    compute_cost_microusd BIGINT NOT NULL DEFAULT 0,
    usage_tokens_total BIGINT NOT NULL DEFAULT 0,
    usage_cost_microusd BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE(org_id, project_id, period_date)
);

CREATE INDEX IF NOT EXISTS idx_usage_records_org_period ON usage_records(org_id, period_date);
CREATE INDEX IF NOT EXISTS idx_usage_records_project_period ON usage_records(project_id, period_date);

INSERT INTO usage_records (org_id, project_id, period_date, runs_count, compute_cost_microusd, usage_cost_microusd)
SELECT COALESCE(p.org_id, ''),
       ud.project_id,
       ud.day,
       COALESCE(SUM(ud.amount) FILTER (WHERE ud.meter = 'runs'), 0),
       COALESCE(SUM(ud.amount) FILTER (WHERE ud.meter = 'compute_cost'), 0),
       COALESCE(SUM(ud.amount) FILTER (WHERE ud.meter = 'token_cost'), 0)
FROM usage_daily ud
LEFT JOIN projects p ON p.id = ud.project_id
WHERE ud.meter IN ('runs', 'compute_cost', 'token_cost')
GROUP BY COALESCE(p.org_id, ''), ud.project_id, ud.day
ON CONFLICT (org_id, project_id, period_date) DO NOTHING;
