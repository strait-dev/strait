-- The function goes back first: it reads a column that goes.
CREATE OR REPLACE FUNCTION workflow_run_cleanup() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    due timestamp with time zone := now();
    lease_end timestamp with time zone;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM workflow_run_steps s WHERE s.run_id = NEW.id AND s.kind = 'defer' AND s.state = 'completed'
    ) THEN
        RETURN NULL;
    END IF;
    IF OLD.state = 'running' THEN
        SELECT a.heartbeat_at + a.lease_duration INTO lease_end
        FROM run_attempts a WHERE a.run_id = NEW.id AND a.attempt_number = OLD.attempt;
        due := GREATEST(due, COALESCE(lease_end, due));
    END IF;
    WITH cleanup AS (
        INSERT INTO runs (project_id, environment_id, kind, definition_id, version_id, job_version, state, attempt,
            max_attempts, queue_name, priority, dispatch_mode, payload, payload_ref, lineage_depth, triggered_by,
            scheduled_at, deadline_at, metadata)
        VALUES (NEW.project_id, NEW.environment_id, 'workflow', NEW.definition_id, NEW.version_id, NEW.job_version,
            'scheduled', 1, NEW.max_attempts, NEW.queue_name, NEW.priority, NEW.dispatch_mode, NEW.payload,
            NEW.payload_ref, NEW.lineage_depth, 'cleanup', due, due + interval '5 minutes',
            -- The cleanup run stays in the trace of its parent.
            jsonb_strip_nulls(jsonb_build_object(
                '_trace_parent', NEW.metadata->'_trace_parent', '_trace_state', NEW.metadata->'_trace_state')))
        RETURNING id, project_id, environment_id, deadline_at, payload_ref
    ),
    -- An input in object storage gets an owner row for the cleanup run too, as TakeBigValues writes it, so the
    -- cleanup run can read it from the value routes and the sweep keeps it while either run refers to it
    -- (specs/bigvalue, TakeOnCopy). The parent owns the value and its row is locked by this update, so the value is
    -- in use; the share lock holds off a sweep until the commit all the same.
    input_ref AS (
        INSERT INTO big_value_refs (project_id, owner_kind, owner_id, value_id)
        SELECT c.project_id, 'run', c.id, v.id
        FROM cleanup c
        CROSS JOIN LATERAL (
            SELECT substring(c.payload_ref->>'key' FROM length('values/' || c.project_id::text || '/') + 1) AS id
        ) k
        JOIN big_values v ON v.project_id = c.project_id
            AND v.id = CASE
                WHEN c.payload_ref->>'key' = 'values/' || c.project_id::text || '/' || k.id
                    AND k.id ~ '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'
                THEN k.id::uuid
            END
            AND v.state IN ('stored', 'used')
        WHERE c.payload_ref IS NOT NULL
        FOR SHARE OF v
        ON CONFLICT DO NOTHING
    ),
    linked AS (
        INSERT INTO workflow_cleanups (parent_run_id, cleanup_run_id, project_id, environment_id)
        SELECT NEW.id, c.id, c.project_id, c.environment_id FROM cleanup c
    )
    INSERT INTO timers (kind, subject_id, project_id, environment_id, fire_at)
    SELECT 'run_deadline', c.id::text, c.project_id, c.environment_id, c.deadline_at FROM cleanup c
    ON CONFLICT (kind, subject_id) DO NOTHING;
    RETURN NULL;
END;
$$;

ALTER TABLE project_settings
    DROP CONSTRAINT project_settings_workflow_limits_check,
    DROP COLUMN workflow_max_steps,
    DROP COLUMN workflow_max_branches,
    DROP COLUMN workflow_cleanup_timeout_secs;
