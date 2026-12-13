-- Usage meters, cost events, cost budgets, cost estimates, and anomaly settings.

CREATE TABLE anomaly_settings (
    org_id text NOT NULL,
    warning_threshold double precision DEFAULT 3.0 NOT NULL,
    critical_threshold double precision DEFAULT 10.0 NOT NULL,
    min_amount_microusd bigint DEFAULT 1000000 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT anomaly_settings_thresholds_check CHECK (((warning_threshold > (0)::double precision) AND (critical_threshold >= warning_threshold))),
    CONSTRAINT anomaly_settings_min_amount_check CHECK (((min_amount_microusd >= 0) AND (min_amount_microusd <= '1000000000000'::bigint)))
);

-- One row per recorded cost. run_id and job_id say which run spent it, for the budgets of a
-- run and of a job.
CREATE TABLE billing_cost_events (
    idempotency_key text NOT NULL,
    org_id text NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    period_date date NOT NULL,
    dispatch_mode text NOT NULL,
    compute_cost_microusd bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    run_id uuid,
    job_id uuid
);

-- A cost budget limits what an organization, a project, a job, or an agent spends in one
-- period. An organization budget names the organization and no project; every other budget
-- names the project, and the organization is the project's. job_id mirrors scope_id for job
-- budgets, so that deleting the job deletes them.
CREATE TABLE cost_budgets (
    id uuid DEFAULT uuidv7() NOT NULL,
    org_id uuid,
    project_id uuid,
    scope_kind text NOT NULL,
    scope_id uuid,
    period text NOT NULL,
    limit_microusd bigint NOT NULL,
    on_breach text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    job_id uuid GENERATED ALWAYS AS (CASE WHEN scope_kind = 'job'::text THEN scope_id END) STORED,
    CONSTRAINT cost_budgets_scope_kind_check CHECK ((scope_kind = ANY (ARRAY['organization'::text, 'project'::text, 'job'::text, 'agent'::text]))),
    CONSTRAINT cost_budgets_owner_check CHECK ((((scope_kind = 'organization'::text) = (project_id IS NULL)) AND ((project_id IS NULL) = (org_id IS NOT NULL)))),
    CONSTRAINT cost_budgets_scope_id_check CHECK (((scope_kind = ANY (ARRAY['job'::text, 'agent'::text])) = (scope_id IS NOT NULL))),
    CONSTRAINT cost_budgets_period_check CHECK ((period = ANY (ARRAY['run'::text, 'day'::text, 'month'::text]))),
    CONSTRAINT cost_budgets_limit_check CHECK ((limit_microusd >= 0)),
    CONSTRAINT cost_budgets_on_breach_check CHECK ((on_breach = ANY (ARRAY['block'::text, 'hold'::text, 'warn'::text])))
);

-- One row per budget, period, and limit that was breached, so the breach is announced once.
CREATE TABLE cost_budget_breaches (
    budget_id uuid NOT NULL,
    period_key text NOT NULL,
    breached_at timestamp with time zone DEFAULT now() NOT NULL
);

-- The cost a claimed run is expected to record. It counts against the budgets until the run's
-- cost is recorded, or the claim it was taken for is no longer the run's.
CREATE TABLE cost_reservations (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    job_id uuid NOT NULL,
    claim_generation bigint NOT NULL,
    amount_microusd bigint NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cost_reservations_amount_check CHECK ((amount_microusd >= 0))
);

-- A run that a budget paused for a person. An open hold has no released_at.
-- approved_budget_ids are the budgets a person let this run pass.
CREATE TABLE cost_holds (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    job_id uuid NOT NULL,
    budget_ids uuid[] NOT NULL,
    reason text NOT NULL,
    held_at timestamp with time zone DEFAULT now() NOT NULL,
    released_at timestamp with time zone,
    released_by text,
    approved_budget_ids uuid[] DEFAULT '{}'::uuid[] NOT NULL
);

CREATE TABLE cost_stats_hourly (
    project_id uuid NOT NULL,
    hour timestamp with time zone NOT NULL,
    usage_cost_microusd bigint DEFAULT 0 CONSTRAINT cost_stats_hourly_ai_cost_microusd_not_null NOT NULL,
    compute_cost_microusd bigint DEFAULT 0 NOT NULL,
    run_count integer DEFAULT 0 NOT NULL,
    reported_cost_microusd bigint DEFAULT 0 NOT NULL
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
    CONSTRAINT usage_daily_meter_check CHECK ((meter = ANY (ARRAY['runs'::text, 'turns'::text, 'actions'::text, 'compute_cost'::text, 'token_cost'::text, 'reported_cost'::text])))
);

ALTER TABLE ONLY anomaly_settings
    ADD CONSTRAINT anomaly_settings_pkey PRIMARY KEY (org_id);

ALTER TABLE ONLY billing_cost_events
    ADD CONSTRAINT billing_cost_events_pkey PRIMARY KEY (idempotency_key);

ALTER TABLE ONLY cost_budgets
    ADD CONSTRAINT cost_budgets_pkey PRIMARY KEY (id);

ALTER TABLE ONLY cost_budgets
    ADD CONSTRAINT cost_budgets_owner_period_key UNIQUE NULLS NOT DISTINCT (org_id, project_id, scope_kind, scope_id, period);

ALTER TABLE ONLY cost_budgets
    ADD CONSTRAINT cost_budgets_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY cost_budget_breaches
    ADD CONSTRAINT cost_budget_breaches_pkey PRIMARY KEY (budget_id, period_key);

ALTER TABLE ONLY cost_budget_breaches
    ADD CONSTRAINT cost_budget_breaches_budget_id_fkey FOREIGN KEY (budget_id) REFERENCES cost_budgets(id) ON DELETE CASCADE;

ALTER TABLE ONLY cost_reservations
    ADD CONSTRAINT cost_reservations_pkey PRIMARY KEY (run_id);

ALTER TABLE ONLY cost_holds
    ADD CONSTRAINT cost_holds_pkey PRIMARY KEY (run_id);

ALTER TABLE ONLY cost_reservations
    ADD CONSTRAINT cost_reservations_run_id_fkey FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE;

ALTER TABLE ONLY cost_holds
    ADD CONSTRAINT cost_holds_run_id_fkey FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE;

ALTER TABLE ONLY cost_stats_hourly
    ADD CONSTRAINT cost_stats_hourly_pkey PRIMARY KEY (project_id, hour);

ALTER TABLE ONLY job_cost_estimates
    ADD CONSTRAINT job_cost_estimates_pkey PRIMARY KEY (job_id);

ALTER TABLE ONLY usage_daily
    ADD CONSTRAINT usage_daily_pkey PRIMARY KEY (project_id, day, meter);

CREATE INDEX idx_billing_cost_events_org_period ON billing_cost_events USING btree (org_id, period_date);

CREATE INDEX idx_billing_cost_events_project_period ON billing_cost_events USING btree (project_id, period_date);

CREATE INDEX idx_cost_stats_hourly_project ON cost_stats_hourly USING btree (project_id, hour DESC);

CREATE INDEX idx_billing_cost_events_project_created ON billing_cost_events USING btree (project_id, created_at);

CREATE INDEX idx_billing_cost_events_project_run ON billing_cost_events USING btree (project_id, run_id);

CREATE INDEX idx_cost_budgets_project ON cost_budgets USING btree (project_id, scope_kind, scope_id);

-- tenant-index: foreign-key
CREATE INDEX idx_cost_budgets_job ON cost_budgets USING btree (job_id) WHERE job_id IS NOT NULL;

CREATE INDEX idx_cost_reservations_project ON cost_reservations USING btree (project_id, job_id);

CREATE INDEX idx_cost_holds_project_open ON cost_holds USING btree (project_id, held_at) WHERE released_at IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_cost_holds_open ON cost_holds USING btree (run_id) WHERE released_at IS NULL;
