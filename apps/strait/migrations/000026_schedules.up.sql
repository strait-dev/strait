-- Schedules: when the schedule leader looks at each cron schedule next. A job or workflow has a
-- row while it may fire; its expression and policies stay on the job or workflow.
--
-- next_fire_at is when to look. pending_since is set when a fire could not be decided and was put
-- off. COALESCE(pending_since, next_fire_at) is the watermark: every scheduled time at or after it
-- is undecided.
CREATE TABLE schedules (
    target_kind text NOT NULL,
    target_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    next_fire_at timestamp with time zone NOT NULL,
    pending_since timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    CONSTRAINT schedules_pkey PRIMARY KEY (target_kind, target_id),
    CONSTRAINT schedules_target_kind_check CHECK ((target_kind = ANY (ARRAY['job'::text, 'workflow'::text])))
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.01, autovacuum_analyze_scale_factor=0.01);

-- Rows that existed before the leader take the definition's last change as their watermark. The
-- leader then replays at most the latest time since that change, and its fire key makes it a no-op
-- when an earlier version already fired it. The backfill runs before row level security is on, and
-- reads jobs and workflows as server code acting across projects.
SELECT set_config('app.current_project_id', '', true);

INSERT INTO schedules (target_kind, target_id, project_id, environment_id, next_fire_at)
SELECT 'job', id, project_id, environment_id, updated_at
FROM jobs
WHERE enabled AND NOT paused AND COALESCE(cron, '') <> ''
UNION ALL
SELECT 'workflow', id, project_id, environment_id, updated_at
FROM workflows
WHERE enabled AND COALESCE(cron, '') <> '';

-- tenant-index: queue-scan
CREATE INDEX idx_schedules_next_fire_at ON schedules (next_fire_at);

CREATE INDEX idx_schedules_project ON schedules (project_id, environment_id);

ALTER TABLE schedules ENABLE ROW LEVEL SECURITY;
ALTER TABLE schedules FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON schedules
    USING (((project_id = rls_project_id()) OR rls_platform()));

-- The triggers arm a schedule in the transaction that changes its definition, whatever writes it.
-- Arming sets the watermark to now: a time before the change belongs to an older expression, or to
-- a paused or disabled period, and is never fired.
CREATE FUNCTION arm_job_schedule() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP <> 'DELETE' AND NEW.enabled AND NOT NEW.paused AND COALESCE(NEW.cron, '') <> '' THEN
        INSERT INTO schedules (target_kind, target_id, project_id, environment_id, next_fire_at)
        VALUES ('job', NEW.id, NEW.project_id, NEW.environment_id, now())
        ON CONFLICT (target_kind, target_id) DO UPDATE
        SET project_id = EXCLUDED.project_id, environment_id = EXCLUDED.environment_id,
            next_fire_at = EXCLUDED.next_fire_at, pending_since = NULL, attempts = 0;
    ELSIF TG_OP <> 'INSERT' THEN
        DELETE FROM schedules WHERE target_kind = 'job' AND target_id = OLD.id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER jobs_arm_schedule_insert AFTER INSERT ON jobs
    FOR EACH ROW WHEN (COALESCE(NEW.cron, '') <> '') EXECUTE FUNCTION arm_job_schedule();

CREATE TRIGGER jobs_arm_schedule_update AFTER UPDATE ON jobs
    FOR EACH ROW WHEN (
        (OLD.cron, OLD.timezone, OLD.enabled, OLD.paused, OLD.project_id)
            IS DISTINCT FROM (NEW.cron, NEW.timezone, NEW.enabled, NEW.paused, NEW.project_id)
        AND (COALESCE(OLD.cron, '') <> '' OR COALESCE(NEW.cron, '') <> '')
    ) EXECUTE FUNCTION arm_job_schedule();

CREATE TRIGGER jobs_arm_schedule_delete AFTER DELETE ON jobs
    FOR EACH ROW WHEN (COALESCE(OLD.cron, '') <> '') EXECUTE FUNCTION arm_job_schedule();

CREATE FUNCTION arm_workflow_schedule() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP <> 'DELETE' AND NEW.enabled AND COALESCE(NEW.cron, '') <> '' THEN
        INSERT INTO schedules (target_kind, target_id, project_id, environment_id, next_fire_at)
        VALUES ('workflow', NEW.id, NEW.project_id, NEW.environment_id, now())
        ON CONFLICT (target_kind, target_id) DO UPDATE
        SET project_id = EXCLUDED.project_id, environment_id = EXCLUDED.environment_id,
            next_fire_at = EXCLUDED.next_fire_at, pending_since = NULL, attempts = 0;
    ELSIF TG_OP <> 'INSERT' THEN
        DELETE FROM schedules WHERE target_kind = 'workflow' AND target_id = OLD.id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER workflows_arm_schedule_insert AFTER INSERT ON workflows
    FOR EACH ROW WHEN (COALESCE(NEW.cron, '') <> '') EXECUTE FUNCTION arm_workflow_schedule();

CREATE TRIGGER workflows_arm_schedule_update AFTER UPDATE ON workflows
    FOR EACH ROW WHEN (
        (OLD.cron, OLD.cron_timezone, OLD.enabled, OLD.project_id)
            IS DISTINCT FROM (NEW.cron, NEW.cron_timezone, NEW.enabled, NEW.project_id)
        AND (COALESCE(OLD.cron, '') <> '' OR COALESCE(NEW.cron, '') <> '')
    ) EXECUTE FUNCTION arm_workflow_schedule();

CREATE TRIGGER workflows_arm_schedule_delete AFTER DELETE ON workflows
    FOR EACH ROW WHEN (COALESCE(OLD.cron, '') <> '') EXECUTE FUNCTION arm_workflow_schedule();

-- A schedule without a time zone of its own follows the project's, so a change makes the leader
-- look again. A time already pending keeps its watermark.
CREATE FUNCTION recheck_project_schedules() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE schedules SET next_fire_at = LEAST(next_fire_at, now()) WHERE project_id = NEW.project_id;
    RETURN NULL;
END;
$$;

CREATE TRIGGER project_settings_recheck_schedules_insert AFTER INSERT ON project_settings
    FOR EACH ROW WHEN (COALESCE(NEW.timezone, '') <> '') EXECUTE FUNCTION recheck_project_schedules();

CREATE TRIGGER project_settings_recheck_schedules_update AFTER UPDATE ON project_settings
    FOR EACH ROW WHEN (OLD.timezone IS DISTINCT FROM NEW.timezone) EXECUTE FUNCTION recheck_project_schedules();

-- The rows a job owns follow it to another environment in the transaction that moves it, so a key
-- of the old environment stops seeing them. A run, and every row written for a run, keeps the
-- environment the run was created in.
CREATE FUNCTION move_job_environment_rows() RETURNS trigger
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

CREATE TRIGGER jobs_move_environment_rows AFTER UPDATE OF environment_id ON jobs
    FOR EACH ROW WHEN (OLD.environment_id IS DISTINCT FROM NEW.environment_id)
    EXECUTE FUNCTION move_job_environment_rows();
