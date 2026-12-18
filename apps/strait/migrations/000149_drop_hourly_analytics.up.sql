-- ClickHouse answers analytics, from run_stats_daily and cost_daily, so nothing fills or reads the
-- hourly tables of Postgres. Their rows were sums of runs and cost events, which stay.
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
    UPDATE run_stats SET environment_id = NEW.environment_id
    WHERE project_id = NEW.project_id AND job_id = NEW.id;
    UPDATE schedules SET environment_id = NEW.environment_id
    WHERE target_kind = 'job' AND target_id = NEW.id;
    RETURN NULL;
END;
$$;

-- safety-ok: no released v2 process reads this table
DROP TABLE job_stats_hourly;
-- safety-ok: no released v2 process reads this table
DROP TABLE cost_stats_hourly;
