SELECT set_config('app.current_project_id', '', true);
SELECT set_config('app.platform_scope', 'on', true);

-- The tables are locked first, in the order of the schedule leader and of every edit: the targets, then the schedules
-- (specs/schedule-locks).
-- safety-ok: the statements below take these locks anyway; this takes them earlier and in the order of the leader
LOCK TABLE jobs, pipelines, workflows IN SHARE ROW EXCLUSIVE MODE;
-- safety-ok: the statements below take this lock anyway; this takes it after those of the targets
LOCK TABLE schedules IN ACCESS EXCLUSIVE MODE;

DROP TRIGGER workflows_arm_schedule_delete ON workflows;
DROP TRIGGER workflows_arm_schedule_update ON workflows;
DROP FUNCTION arm_workflow_schedule();
DROP TRIGGER jobs_arm_schedule_insert ON jobs;
DROP TRIGGER jobs_arm_schedule_update ON jobs;
DROP TRIGGER jobs_arm_schedule_delete ON jobs;
DROP TRIGGER pipelines_arm_schedule_insert ON pipelines;
DROP TRIGGER pipelines_arm_schedule_update ON pipelines;
DROP TRIGGER pipelines_arm_schedule_delete ON pipelines;
DROP FUNCTION put_default_schedule(uuid, uuid, text, uuid, text, text, text, text);
DROP FUNCTION arm_target_schedules(uuid, text, uuid);
DROP FUNCTION lock_target_schedules(uuid, text, uuid);

-- The older schema has one schedule for a job or pipeline, its cron, and a row only while it may fire.
DELETE FROM schedules s
WHERE s.id <> s.target_id OR s.paused_at IS NOT NULL
   OR (s.target_kind = 'job' AND NOT EXISTS (
        SELECT 1 FROM jobs j WHERE j.id = s.target_id AND j.enabled AND NOT j.paused AND COALESCE(j.cron, '') <> ''))
   OR (s.target_kind = 'pipeline' AND NOT EXISTS (
        SELECT 1 FROM pipelines p WHERE p.id = s.target_id AND p.enabled AND COALESCE(p.cron, '') <> ''))
   OR s.target_kind = 'workflow';

DROP INDEX idx_schedules_target_name;
ALTER TABLE schedules DROP CONSTRAINT schedules_overlap_policy_check;
ALTER TABLE schedules DROP CONSTRAINT schedules_name_check;
ALTER TABLE schedules DROP CONSTRAINT schedules_target_kind_check;
ALTER TABLE schedules ADD CONSTRAINT schedules_target_kind_check CHECK (target_kind IN ('job', 'pipeline'));
ALTER TABLE schedules DROP CONSTRAINT schedules_pkey;
ALTER TABLE schedules ADD CONSTRAINT schedules_pkey PRIMARY KEY (target_kind, target_id);
ALTER TABLE schedules
    DROP COLUMN id,
    DROP COLUMN name,
    DROP COLUMN cron,
    DROP COLUMN timezone,
    DROP COLUMN overlap_policy,
    DROP COLUMN payload,
    DROP COLUMN paused_at,
    DROP COLUMN pause_reason,
    DROP COLUMN created_by,
    DROP COLUMN created_at,
    DROP COLUMN updated_at,
    DROP COLUMN last_fired_at,
    DROP COLUMN last_run_id,
    DROP COLUMN last_refused_at,
    DROP COLUMN last_refused_reason;

CREATE OR REPLACE FUNCTION arm_job_schedule() RETURNS trigger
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

CREATE OR REPLACE FUNCTION arm_pipeline_schedule()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP <> 'DELETE' AND NEW.enabled AND COALESCE(NEW.cron, '') <> '' THEN
        INSERT INTO schedules (target_kind, target_id, project_id, environment_id, next_fire_at)
        VALUES ('pipeline', NEW.id, NEW.project_id, NEW.environment_id, now())
        ON CONFLICT (target_kind, target_id) DO UPDATE
        SET project_id = EXCLUDED.project_id, environment_id = EXCLUDED.environment_id,
            next_fire_at = EXCLUDED.next_fire_at, pending_since = NULL, attempts = 0;
    ELSIF TG_OP <> 'INSERT' THEN
        DELETE FROM schedules WHERE target_kind = 'pipeline' AND target_id = OLD.id;
    END IF;
    RETURN NULL;
END;
$function$;

CREATE TRIGGER pipelines_arm_schedule_insert AFTER INSERT ON pipelines
    FOR EACH ROW WHEN (COALESCE(NEW.cron, '') <> '') EXECUTE FUNCTION arm_pipeline_schedule();

CREATE TRIGGER pipelines_arm_schedule_update AFTER UPDATE ON pipelines
    FOR EACH ROW WHEN (
        (OLD.cron, OLD.cron_timezone, OLD.enabled, OLD.project_id)
            IS DISTINCT FROM (NEW.cron, NEW.cron_timezone, NEW.enabled, NEW.project_id)
        AND (COALESCE(OLD.cron, '') <> '' OR COALESCE(NEW.cron, '') <> '')
    ) EXECUTE FUNCTION arm_pipeline_schedule();

CREATE TRIGGER pipelines_arm_schedule_delete AFTER DELETE ON pipelines
    FOR EACH ROW WHEN (COALESCE(OLD.cron, '') <> '') EXECUTE FUNCTION arm_pipeline_schedule();

CREATE OR REPLACE FUNCTION recheck_project_schedules() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE schedules SET next_fire_at = LEAST(next_fire_at, now()) WHERE project_id = NEW.project_id;
    RETURN NULL;
END;
$$;
