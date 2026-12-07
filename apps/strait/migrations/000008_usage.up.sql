-- Usage meters, cost events, cost estimates, and anomaly thresholds.

CREATE TABLE anomaly_settings (
    org_id text NOT NULL,
    warning_threshold double precision DEFAULT 3.0 NOT NULL,
    critical_threshold double precision DEFAULT 10.0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT anomaly_settings_thresholds_check CHECK (((warning_threshold > (0)::double precision) AND (critical_threshold >= warning_threshold)))
);

CREATE TABLE billing_cost_events (
    idempotency_key text NOT NULL,
    org_id text NOT NULL,
    project_id uuid NOT NULL,
    period_date date NOT NULL,
    execution_mode text NOT NULL,
    compute_cost_microusd bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE cost_stats_hourly (
    project_id uuid NOT NULL,
    hour timestamp with time zone NOT NULL,
    usage_cost_microusd bigint DEFAULT 0 CONSTRAINT cost_stats_hourly_ai_cost_microusd_not_null NOT NULL,
    compute_cost_microusd bigint DEFAULT 0 NOT NULL,
    run_count integer DEFAULT 0 NOT NULL
);

CREATE TABLE job_cost_estimates (
    job_id uuid NOT NULL,
    avg_cost_microusd bigint DEFAULT 0 NOT NULL,
    sample_count integer DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE usage_daily (
    project_id uuid NOT NULL,
    day date NOT NULL,
    meter text NOT NULL,
    amount bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT usage_daily_amount_check CHECK ((amount >= 0)),
    CONSTRAINT usage_daily_meter_check CHECK ((meter = ANY (ARRAY['runs'::text, 'turns'::text, 'actions'::text, 'compute_cost'::text, 'token_cost'::text])))
);

ALTER TABLE ONLY anomaly_settings
    ADD CONSTRAINT anomaly_settings_pkey PRIMARY KEY (org_id);

ALTER TABLE ONLY billing_cost_events
    ADD CONSTRAINT billing_cost_events_pkey PRIMARY KEY (idempotency_key);

ALTER TABLE ONLY cost_stats_hourly
    ADD CONSTRAINT cost_stats_hourly_pkey PRIMARY KEY (project_id, hour);

ALTER TABLE ONLY job_cost_estimates
    ADD CONSTRAINT job_cost_estimates_pkey PRIMARY KEY (job_id);

ALTER TABLE ONLY usage_daily
    ADD CONSTRAINT usage_daily_pkey PRIMARY KEY (project_id, day, meter);

CREATE INDEX idx_billing_cost_events_org_period ON billing_cost_events USING btree (org_id, period_date);

CREATE INDEX idx_billing_cost_events_project_period ON billing_cost_events USING btree (project_id, period_date);

CREATE INDEX idx_cost_stats_hourly_project ON cost_stats_hourly USING btree (project_id, hour DESC);
