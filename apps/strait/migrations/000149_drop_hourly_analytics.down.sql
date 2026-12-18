CREATE TABLE cost_stats_hourly (
    project_id uuid NOT NULL,
    hour timestamp with time zone NOT NULL,
    usage_cost_microusd bigint DEFAULT 0 CONSTRAINT cost_stats_hourly_ai_cost_microusd_not_null NOT NULL,
    compute_cost_microusd bigint DEFAULT 0 NOT NULL,
    run_count integer DEFAULT 0 NOT NULL,
    reported_cost_microusd bigint DEFAULT 0 NOT NULL
);

ALTER TABLE ONLY cost_stats_hourly
    ADD CONSTRAINT cost_stats_hourly_pkey PRIMARY KEY (project_id, hour);
CREATE INDEX idx_cost_stats_hourly_project ON cost_stats_hourly USING btree (project_id, hour DESC);
ALTER TABLE cost_stats_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE cost_stats_hourly FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON cost_stats_hourly USING (((project_id = rls_project_id()) OR rls_platform()));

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

ALTER TABLE ONLY job_stats_hourly
    ADD CONSTRAINT job_stats_hourly_pkey PRIMARY KEY (job_id, hour);
CREATE INDEX idx_job_stats_hourly_project ON job_stats_hourly USING btree (project_id, hour);
ALTER TABLE job_stats_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_stats_hourly FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON job_stats_hourly USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE OR REPLACE FUNCTION move_job_environment_rows() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE batch_buffer SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE batch_operations SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE canary_deployments SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE debounce_pending SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE enqueue_outbox SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE enqueue_outbox_history SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE job_memory SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE job_slos SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE job_stats_hourly SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE run_stats SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE schedules SET environment_id = NEW.environment_id
    WHERE target_kind = 'job' AND target_id = NEW.id;
    RETURN NULL;
END;
$$;
