-- SLOs, health scores, statistics, cache namespace versions, and bookkeeping.

CREATE TABLE cache_namespace_versions (
    namespace text NOT NULL,
    cache_key text NOT NULL,
    version bigint DEFAULT 1 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE endpoint_health_scores (
    endpoint_url text NOT NULL,
    health_score double precision DEFAULT 100.0 NOT NULL,
    success_rate double precision DEFAULT 1.0 NOT NULL,
    timeout_rate double precision DEFAULT 0.0 NOT NULL,
    latency_score double precision DEFAULT 1.0 NOT NULL,
    total_requests bigint DEFAULT 0 NOT NULL,
    last_latency_ms double precision DEFAULT 0.0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    error_rate double precision DEFAULT 0.0
);

CREATE TABLE job_slo_evaluations (
    id uuid DEFAULT uuidv7() NOT NULL,
    slo_id uuid NOT NULL,
    current_value double precision NOT NULL,
    budget_remaining double precision NOT NULL,
    evaluated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE job_slos (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    metric text NOT NULL,
    target double precision NOT NULL,
    window_hours integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT job_slos_metric_check CHECK ((metric = ANY (ARRAY['success_rate'::text, 'p95_latency_secs'::text, 'p99_latency_secs'::text]))),
    CONSTRAINT job_slos_window_hours_check CHECK ((window_hours = ANY (ARRAY[24, 168, 720])))
);

CREATE TABLE job_stats_hourly (
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    hour timestamp with time zone NOT NULL,
    total integer DEFAULT 0 NOT NULL,
    completed integer DEFAULT 0 NOT NULL,
    failed integer DEFAULT 0 NOT NULL,
    timed_out integer DEFAULT 0 NOT NULL,
    canceled integer DEFAULT 0 NOT NULL,
    avg_duration_ms bigint,
    p95_duration_ms bigint,
    total_cost_microusd bigint DEFAULT 0
);

CREATE TABLE query_plan_baselines (
    query_name text NOT NULL,
    top_node_type text NOT NULL,
    est_total_cost double precision NOT NULL,
    plan_json jsonb NOT NULL,
    captured_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE schema_version (
    id integer DEFAULT 1 NOT NULL,
    version integer NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT schema_version_id_check CHECK ((id = 1))
);

ALTER TABLE ONLY cache_namespace_versions
    ADD CONSTRAINT cache_namespace_versions_pkey PRIMARY KEY (namespace, cache_key);

ALTER TABLE ONLY endpoint_health_scores
    ADD CONSTRAINT endpoint_health_scores_pkey PRIMARY KEY (endpoint_url);

ALTER TABLE ONLY job_slo_evaluations
    ADD CONSTRAINT job_slo_evaluations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_slos
    ADD CONSTRAINT job_slos_job_id_metric_window_hours_key UNIQUE (job_id, metric, window_hours);

ALTER TABLE ONLY job_slos
    ADD CONSTRAINT job_slos_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_stats_hourly
    ADD CONSTRAINT job_stats_hourly_pkey PRIMARY KEY (job_id, hour);

ALTER TABLE ONLY query_plan_baselines
    ADD CONSTRAINT query_plan_baselines_pkey PRIMARY KEY (query_name);

ALTER TABLE ONLY schema_version
    ADD CONSTRAINT schema_version_pkey PRIMARY KEY (id);

CREATE INDEX idx_endpoint_health_scores_score ON endpoint_health_scores USING btree (health_score);

CREATE INDEX idx_job_slo_evaluations_slo_id ON job_slo_evaluations USING btree (slo_id, evaluated_at DESC);

CREATE INDEX idx_job_stats_hourly_project ON job_stats_hourly USING btree (project_id, hour);

ALTER TABLE ONLY job_slo_evaluations
    ADD CONSTRAINT job_slo_evaluations_slo_id_fkey FOREIGN KEY (slo_id) REFERENCES job_slos(id) ON DELETE CASCADE;

ALTER TABLE ONLY job_slos
    ADD CONSTRAINT job_slos_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

INSERT INTO schema_version (version) VALUES (219);
