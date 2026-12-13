CREATE TABLE IF NOT EXISTS usage_daily (
    project_id TEXT NOT NULL,
    day DATE NOT NULL,
    meter TEXT NOT NULL,
    amount BIGINT NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (project_id, day, meter),
    CONSTRAINT usage_daily_meter_check CHECK (meter IN ('runs', 'turns', 'actions', 'compute_cost', 'token_cost')),
    CONSTRAINT usage_daily_amount_check CHECK (amount >= 0)
);
