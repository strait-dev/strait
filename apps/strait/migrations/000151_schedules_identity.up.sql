-- A schedule is a thing of its own: it has an id, a name and its own definition, and a job, pipeline or workflow can
-- have several. The schedule that was the cron of a job or pipeline keeps the id of its target, so the fire keys
-- of its times stay the same and no time fires twice across this migration.
--
-- next_fire_at, pending_since and attempts keep their meaning and their values.
SELECT set_config('app.current_project_id', '', true);
SELECT set_config('app.platform_scope', 'on', true);

-- The tables are locked first, in the order of the schedule leader and of every edit: the targets, then the schedules
-- (specs/schedule-locks). Taken as the statements below reach them, the lock of workflows would come after that of
-- schedules, and an edit of a workflow that waits for its schedules would wait on this file while it waits on the edit.
-- safety-ok: the statements below take these locks anyway; this takes them earlier and in the order of the leader
LOCK TABLE jobs, pipelines, workflows IN SHARE ROW EXCLUSIVE MODE;
-- safety-ok: the statements below take this lock anyway; this takes it after those of the targets
LOCK TABLE schedules IN ACCESS EXCLUSIVE MODE;

DROP TRIGGER jobs_arm_schedule_insert ON jobs;
DROP TRIGGER jobs_arm_schedule_update ON jobs;
DROP TRIGGER jobs_arm_schedule_delete ON jobs;
DROP TRIGGER pipelines_arm_schedule_insert ON pipelines;
DROP TRIGGER pipelines_arm_schedule_update ON pipelines;
DROP TRIGGER pipelines_arm_schedule_delete ON pipelines;

-- safety-ok: the table has one small row for each schedule, and no deployed database has any
ALTER TABLE schedules
    ADD COLUMN id uuid,
    ADD COLUMN name text,
    ADD COLUMN cron text,
    -- Null follows the project's time zone.
    ADD COLUMN timezone text,
    ADD COLUMN overlap_policy text,
    ADD COLUMN payload jsonb,
    ADD COLUMN paused_at timestamp with time zone,
    ADD COLUMN pause_reason text,
    ADD COLUMN created_by text,
    ADD COLUMN created_at timestamp with time zone DEFAULT now() NOT NULL,
    ADD COLUMN updated_at timestamp with time zone DEFAULT now() NOT NULL,
    ADD COLUMN last_fired_at timestamp with time zone,
    ADD COLUMN last_run_id uuid,
    -- The last time that was decided without a run, and why.
    ADD COLUMN last_refused_at timestamp with time zone,
    ADD COLUMN last_refused_reason text;

-- The cron of a job or pipeline that was turned off had no row. Its schedule starts from now.
INSERT INTO schedules (target_kind, target_id, project_id, environment_id, next_fire_at)
SELECT 'job', id, project_id, environment_id, now() FROM jobs WHERE COALESCE(cron, '') <> ''
UNION ALL
SELECT 'pipeline', id, project_id, environment_id, now() FROM pipelines WHERE COALESCE(cron, '') <> ''
ON CONFLICT (target_kind, target_id) DO NOTHING;

UPDATE schedules s
SET id = j.id, name = 'default', cron = j.cron, timezone = NULLIF(j.timezone, ''),
    overlap_policy = j.cron_overlap_policy, created_by = j.created_by, created_at = j.created_at, updated_at = j.updated_at
FROM jobs j WHERE s.target_kind = 'job' AND j.id = s.target_id AND COALESCE(j.cron, '') <> '';
UPDATE schedules s
SET id = p.id, name = 'default', cron = p.cron, timezone = NULLIF(p.cron_timezone, ''),
    overlap_policy = p.cron_overlap_policy, created_by = p.created_by, created_at = p.created_at, updated_at = p.updated_at
FROM pipelines p WHERE s.target_kind = 'pipeline' AND p.id = s.target_id AND COALESCE(p.cron, '') <> '';
-- A row with nothing to fire was parked by the leader.
DELETE FROM schedules WHERE id IS NULL;

ALTER TABLE schedules DROP CONSTRAINT schedules_pkey;
-- safety-ok: the table has one small row for each schedule, and no deployed database has any
ALTER TABLE schedules ADD CONSTRAINT schedules_pkey PRIMARY KEY (id);
ALTER TABLE schedules ALTER COLUMN id SET DEFAULT uuidv7();
-- safety-ok: the table has one small row for each schedule, and no deployed database has any
ALTER TABLE schedules ALTER COLUMN name SET NOT NULL;
-- safety-ok: the table has one small row for each schedule, and no deployed database has any
ALTER TABLE schedules ALTER COLUMN cron SET NOT NULL;
ALTER TABLE schedules ALTER COLUMN overlap_policy SET DEFAULT 'allow';
-- safety-ok: the table has one small row for each schedule, and no deployed database has any
ALTER TABLE schedules ALTER COLUMN overlap_policy SET NOT NULL;
ALTER TABLE schedules DROP CONSTRAINT schedules_target_kind_check;
-- safety-ok: the table has one small row for each schedule, and no deployed database has any
ALTER TABLE schedules
    ADD CONSTRAINT schedules_target_kind_check CHECK (target_kind IN ('job', 'pipeline', 'workflow')),
    ADD CONSTRAINT schedules_name_check CHECK (char_length(name) BETWEEN 1 AND 255),
    ADD CONSTRAINT schedules_overlap_policy_check CHECK (overlap_policy IN ('allow', 'skip', 'cancel_running'));

-- It also finds the schedules of a target.
-- safety-ok: the table has one small row for each schedule, and no deployed database has any
CREATE UNIQUE INDEX idx_schedules_target_name ON schedules (project_id, target_kind, target_id, name);

-- Arming sets the watermark to now: a time before it belongs to an older definition or to a time the schedule or its
-- target was off, and is never fired. Whatever locks several schedules locks them in the order of their ids, as the
-- leader does.
CREATE FUNCTION lock_target_schedules(project uuid, kind text, target uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM 1 FROM schedules WHERE project_id = project AND target_kind = kind AND target_id = target
    ORDER BY id FOR UPDATE;
END;
$$;

CREATE FUNCTION arm_target_schedules(project uuid, kind text, target uuid) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    UPDATE schedules SET next_fire_at = now(), pending_since = NULL, attempts = 0
    WHERE project_id = project AND target_kind = kind AND target_id = target AND paused_at IS NULL;
END;
$$;

-- The default schedule of a job or pipeline has the id of its target and follows the cron on it.
CREATE FUNCTION put_default_schedule(
    project uuid, environment uuid, kind text, target uuid, expr text, zone text, overlap text, author text
) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF COALESCE(expr, '') = '' THEN
        DELETE FROM schedules WHERE id = target AND target_kind = kind;
        RETURN;
    END IF;
    INSERT INTO schedules AS s (id, target_kind, target_id, project_id, environment_id, name,
                                cron, timezone, overlap_policy, created_by, next_fire_at)
    VALUES (target, kind, target, project, environment,
            CASE WHEN EXISTS (
                SELECT 1 FROM schedules t
                WHERE t.project_id = project AND t.target_kind = kind AND t.target_id = target
                  AND t.name = 'default' AND t.id <> target
            ) THEN 'default-' || uuidv7() ELSE 'default' END,
            expr, NULLIF(zone, ''), overlap, author, now())
    ON CONFLICT (id) DO UPDATE
    SET cron = EXCLUDED.cron, timezone = EXCLUDED.timezone, overlap_policy = EXCLUDED.overlap_policy, updated_at = now(),
        next_fire_at = CASE WHEN s.paused_at IS NULL
                             AND (s.cron, s.timezone) IS DISTINCT FROM (EXCLUDED.cron, EXCLUDED.timezone)
                            THEN now() ELSE s.next_fire_at END,
        pending_since = CASE WHEN (s.cron, s.timezone) IS DISTINCT FROM (EXCLUDED.cron, EXCLUDED.timezone)
                             THEN NULL ELSE s.pending_since END,
        attempts = CASE WHEN (s.cron, s.timezone) IS DISTINCT FROM (EXCLUDED.cron, EXCLUDED.timezone)
                        THEN 0 ELSE s.attempts END;
END;
$$;

CREATE OR REPLACE FUNCTION arm_job_schedule() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM put_default_schedule(NEW.project_id, NEW.environment_id, 'job', NEW.id,
                                     NEW.cron, NEW.timezone, NEW.cron_overlap_policy, NEW.created_by);
        RETURN NULL;
    END IF;
    PERFORM lock_target_schedules(OLD.project_id, 'job', OLD.id);
    IF TG_OP = 'DELETE' THEN
        DELETE FROM schedules WHERE project_id = OLD.project_id AND target_kind = 'job' AND target_id = OLD.id;
        RETURN NULL;
    END IF;
    IF (COALESCE(OLD.cron, ''), COALESCE(OLD.timezone, ''), OLD.cron_overlap_policy)
        IS DISTINCT FROM (COALESCE(NEW.cron, ''), COALESCE(NEW.timezone, ''), NEW.cron_overlap_policy)
        AND (COALESCE(OLD.cron, '') <> '' OR COALESCE(NEW.cron, '') <> '') THEN
        PERFORM put_default_schedule(NEW.project_id, NEW.environment_id, 'job', NEW.id,
                                     NEW.cron, NEW.timezone, NEW.cron_overlap_policy, NEW.updated_by);
    END IF;
    IF (OLD.enabled, OLD.paused) IS DISTINCT FROM (NEW.enabled, NEW.paused) THEN
        PERFORM arm_target_schedules(NEW.project_id, 'job', NEW.id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER jobs_arm_schedule_insert AFTER INSERT ON jobs
    FOR EACH ROW WHEN (COALESCE(NEW.cron, '') <> '') EXECUTE FUNCTION arm_job_schedule();

-- A move to another environment only takes the locks here. move_job_environment_rows moves the rows.
CREATE TRIGGER jobs_arm_schedule_update AFTER UPDATE ON jobs
    FOR EACH ROW WHEN (
        (OLD.cron, OLD.timezone, OLD.cron_overlap_policy, OLD.enabled, OLD.paused, OLD.environment_id)
            IS DISTINCT FROM (NEW.cron, NEW.timezone, NEW.cron_overlap_policy, NEW.enabled, NEW.paused, NEW.environment_id)
    ) EXECUTE FUNCTION arm_job_schedule();

CREATE TRIGGER jobs_arm_schedule_delete AFTER DELETE ON jobs
    FOR EACH ROW EXECUTE FUNCTION arm_job_schedule();

CREATE OR REPLACE FUNCTION arm_pipeline_schedule() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM put_default_schedule(NEW.project_id, NEW.environment_id, 'pipeline', NEW.id,
                                     NEW.cron, NEW.cron_timezone, NEW.cron_overlap_policy, NEW.created_by);
        RETURN NULL;
    END IF;
    PERFORM lock_target_schedules(OLD.project_id, 'pipeline', OLD.id);
    IF TG_OP = 'DELETE' THEN
        DELETE FROM schedules WHERE project_id = OLD.project_id AND target_kind = 'pipeline' AND target_id = OLD.id;
        RETURN NULL;
    END IF;
    IF OLD.environment_id IS DISTINCT FROM NEW.environment_id THEN
        UPDATE schedules SET environment_id = NEW.environment_id
        WHERE project_id = NEW.project_id AND target_kind = 'pipeline' AND target_id = NEW.id;
    END IF;
    IF (COALESCE(OLD.cron, ''), COALESCE(OLD.cron_timezone, ''), OLD.cron_overlap_policy)
        IS DISTINCT FROM (COALESCE(NEW.cron, ''), COALESCE(NEW.cron_timezone, ''), NEW.cron_overlap_policy)
        AND (COALESCE(OLD.cron, '') <> '' OR COALESCE(NEW.cron, '') <> '') THEN
        PERFORM put_default_schedule(NEW.project_id, NEW.environment_id, 'pipeline', NEW.id,
                                     NEW.cron, NEW.cron_timezone, NEW.cron_overlap_policy, NEW.updated_by);
    END IF;
    IF OLD.enabled IS DISTINCT FROM NEW.enabled THEN
        PERFORM arm_target_schedules(NEW.project_id, 'pipeline', NEW.id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER pipelines_arm_schedule_insert AFTER INSERT ON pipelines
    FOR EACH ROW WHEN (COALESCE(NEW.cron, '') <> '') EXECUTE FUNCTION arm_pipeline_schedule();

CREATE TRIGGER pipelines_arm_schedule_update AFTER UPDATE ON pipelines
    FOR EACH ROW WHEN (
        (OLD.cron, OLD.cron_timezone, OLD.cron_overlap_policy, OLD.enabled, OLD.environment_id)
            IS DISTINCT FROM (NEW.cron, NEW.cron_timezone, NEW.cron_overlap_policy, NEW.enabled, NEW.environment_id)
    ) EXECUTE FUNCTION arm_pipeline_schedule();

CREATE TRIGGER pipelines_arm_schedule_delete AFTER DELETE ON pipelines
    FOR EACH ROW EXECUTE FUNCTION arm_pipeline_schedule();

CREATE FUNCTION arm_workflow_schedule() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM lock_target_schedules(OLD.project_id, 'workflow', OLD.id);
    IF TG_OP = 'DELETE' THEN
        DELETE FROM schedules WHERE project_id = OLD.project_id AND target_kind = 'workflow' AND target_id = OLD.id;
        RETURN NULL;
    END IF;
    IF OLD.environment_id IS DISTINCT FROM NEW.environment_id THEN
        UPDATE schedules SET environment_id = NEW.environment_id
        WHERE project_id = NEW.project_id AND target_kind = 'workflow' AND target_id = NEW.id;
    END IF;
    IF (OLD.enabled, OLD.archived_at IS NULL) IS DISTINCT FROM (NEW.enabled, NEW.archived_at IS NULL) THEN
        PERFORM arm_target_schedules(NEW.project_id, 'workflow', NEW.id);
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER workflows_arm_schedule_update AFTER UPDATE ON workflows
    FOR EACH ROW WHEN (
        (OLD.enabled, OLD.archived_at, OLD.environment_id)
            IS DISTINCT FROM (NEW.enabled, NEW.archived_at, NEW.environment_id)
    ) EXECUTE FUNCTION arm_workflow_schedule();

CREATE TRIGGER workflows_arm_schedule_delete AFTER DELETE ON workflows
    FOR EACH ROW EXECUTE FUNCTION arm_workflow_schedule();

-- A paused schedule is looked at again when it is resumed, not when the time zone of the project changes.
CREATE OR REPLACE FUNCTION recheck_project_schedules() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    PERFORM 1 FROM schedules WHERE project_id = NEW.project_id ORDER BY id FOR UPDATE;
    UPDATE schedules SET next_fire_at = LEAST(next_fire_at, now())
    WHERE project_id = NEW.project_id AND paused_at IS NULL;
    RETURN NULL;
END;
$$;
