-- A pipeline run is a row of runs with kind pipeline, and pipeline_runs is a view over those rows.
--   undo_on_failure    read from the pipeline version the run was made from, which never changes.
--   waits_for_undo_of  a row of pipeline_undo_waits, which only the retry of a run under undo has.
-- Both tables take no write until the end, so no pipeline run is written to the table that goes away.
SELECT set_config('app.platform_scope', 'on', true);
-- safety-ok: no deployed database has a pipeline run, so the move takes no time
LOCK TABLE pipeline_runs, runs IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE pipeline_undo_waits (
    run_id uuid PRIMARY KEY REFERENCES runs (id) ON DELETE CASCADE,
    project_id uuid NOT NULL,
    waits_for_undo_of uuid NOT NULL
);
CREATE INDEX idx_pipeline_undo_waits_for ON pipeline_undo_waits (project_id, waits_for_undo_of);
ALTER TABLE pipeline_undo_waits ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_undo_waits FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON pipeline_undo_waits
    USING (project_id = rls_project_id() OR rls_platform());

-- The version of a run is its updated_at in microseconds. A cache_version of that size was made from
-- one by the down migration and gives it back; a smaller one counted updates, and every time is above
-- it.
INSERT INTO runs (
    id, kind, definition_id, project_id, environment_id, state, triggered_by, payload, error,
    started_at, finished_at, deadline_at, created_at, updated_at, job_version, max_parallel_steps,
    replay_of_run_id, parent_run_id, pipeline_step_run_id, created_by, pipeline_version_id, tags,
    trace_context, pipeline_snapshot_id, expected_completion_at, undo_state, failure_reason)
SELECT id, 'pipeline', pipeline_id, project_id, environment_id, status, triggered_by, payload, error,
       started_at, finished_at, expires_at, created_at,
       CASE WHEN cache_version > 1000000000000000
            THEN timestamptz 'epoch' + cache_version * interval '1 microsecond'
            ELSE GREATEST(created_at, started_at, finished_at) END,
       pipeline_version, max_parallel_steps,
       retry_of_run_id, parent_pipeline_run_id, parent_step_run_id, created_by, pipeline_version_id, tags,
       trace_context, pipeline_snapshot_id, expected_completion_at, undo_state,
       CASE WHEN status = 'failed' THEN COALESCE(failure_reason, 'system_error') END
FROM pipeline_runs;

INSERT INTO pipeline_undo_waits (run_id, project_id, waits_for_undo_of)
SELECT id, project_id, waits_for_undo_of FROM pipeline_runs WHERE waits_for_undo_of IS NOT NULL;

-- No code writes webhook_deliveries.pipeline_run_id, and no index covers it. A reference to runs would
-- read the whole table for each job run that retention deletes.
ALTER TABLE webhook_deliveries DROP CONSTRAINT webhook_deliveries_pipeline_run_id_fkey;

-- Deleting a run looks for its rows in these tables. This is the one that had no index for it.
-- tenant-index: queue-scan
-- safety-ok: no deployed database has a pipeline run
CREATE INDEX idx_pipeline_step_approvals_run ON pipeline_step_approvals (pipeline_run_id);

-- safety-ok: no deployed database has a pipeline run
ALTER TABLE compensation_runs
    DROP CONSTRAINT compensation_runs_pipeline_run_id_fkey,
    ADD CONSTRAINT compensation_runs_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES runs (id) ON DELETE CASCADE;
-- safety-ok: no deployed database has a pipeline run
ALTER TABLE pipeline_run_labels
    DROP CONSTRAINT pipeline_run_labels_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_run_labels_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES runs (id) ON DELETE CASCADE;
-- safety-ok: no deployed database has a pipeline run
ALTER TABLE pipeline_step_approvals
    DROP CONSTRAINT pipeline_step_approvals_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_step_approvals_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES runs (id) ON DELETE CASCADE;
-- safety-ok: no deployed database has a pipeline run
ALTER TABLE pipeline_step_decisions
    DROP CONSTRAINT pipeline_step_decisions_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_step_decisions_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES runs (id) ON DELETE CASCADE;
-- safety-ok: no deployed database has a pipeline run
ALTER TABLE pipeline_step_runs
    DROP CONSTRAINT pipeline_step_runs_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_step_runs_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES runs (id) ON DELETE CASCADE;

-- safety-ok: its rows are in runs, and the view below takes its name in the same transaction
DROP TABLE pipeline_runs;

-- security_invoker makes the caller's own rights and row level security on runs decide, not those of
-- the view's owner. index_state is here for the indexes of runs, which name it and never state.
CREATE VIEW pipeline_runs WITH (security_invoker = true) AS
SELECT r.id,
       r.definition_id AS pipeline_id,
       r.project_id,
       r.environment_id,
       r.state AS status,
       r.triggered_by,
       r.payload,
       r.error,
       r.started_at,
       r.finished_at,
       r.deadline_at AS expires_at,
       r.created_at,
       r.job_version AS pipeline_version,
       r.max_parallel_steps,
       r.replay_of_run_id AS retry_of_run_id,
       r.parent_run_id AS parent_pipeline_run_id,
       r.created_by,
       r.pipeline_version_id,
       r.tags,
       r.pipeline_step_run_id AS parent_step_run_id,
       r.trace_context,
       r.pipeline_snapshot_id,
       r.expected_completion_at,
       (extract(epoch FROM r.updated_at) * 1000000)::bigint AS cache_version,
       r.undo_state,
       r.failure_reason,
       COALESCE((SELECT v.undo_on_failure FROM pipeline_versions v
                 WHERE v.pipeline_id = r.definition_id AND v.version = r.job_version), false) AS undo_on_failure,
       CASE WHEN r.replay_of_run_id IS NOT NULL
            THEN (SELECT u.waits_for_undo_of FROM pipeline_undo_waits u WHERE u.run_id = r.id)
       END AS waits_for_undo_of,
       r.kind,
       r.index_state
FROM runs r
WHERE r.kind = 'pipeline'
WITH LOCAL CHECK OPTION;

ALTER VIEW pipeline_runs ALTER COLUMN kind SET DEFAULT 'pipeline';
ALTER VIEW pipeline_runs ALTER COLUMN status SET DEFAULT 'running';
ALTER VIEW pipeline_runs ALTER COLUMN max_parallel_steps SET DEFAULT 0;

-- One event for each change of a pipeline run. A job run pays the test in WHEN and nothing else.
CREATE OR REPLACE FUNCTION capture_pipeline_run()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
DECLARE
    r runs := CASE WHEN TG_OP = 'DELETE' THEN OLD ELSE NEW END;
BEGIN
    IF TG_OP <> 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        VALUES (r.project_id,
                CASE TG_OP WHEN 'INSERT' THEN 'pipeline_run.created' ELSE 'pipeline_run.deleted' END,
                'pipeline_run', r.id::text,
                jsonb_build_object(
                    'pipeline_run_id', r.id, 'pipeline_id', r.definition_id, 'project_id', r.project_id,
                    'state', r.state, 'triggered_by', r.triggered_by,
                    'created_at', r.created_at, 'started_at', r.started_at, 'finished_at', r.finished_at));
        RETURN NULL;
    END IF;
    IF NEW.state IS DISTINCT FROM OLD.state THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        VALUES (r.project_id, 'pipeline_run.state_changed', 'pipeline_run', r.id::text,
                jsonb_build_object(
                    'pipeline_run_id', r.id, 'pipeline_id', r.definition_id, 'project_id', r.project_id,
                    'state', r.state, 'from', OLD.state, 'triggered_by', r.triggered_by,
                    'undo_state', r.undo_state, 'failure_reason', r.failure_reason,
                    'created_at', r.created_at, 'started_at', r.started_at, 'finished_at', r.finished_at));
    END IF;
    IF NEW.undo_state IS DISTINCT FROM OLD.undo_state THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        VALUES (r.project_id, 'pipeline_run.undo_changed', 'pipeline_run', r.id::text,
                jsonb_build_object(
                    'pipeline_run_id', r.id, 'pipeline_id', r.definition_id, 'project_id', r.project_id,
                    'state', r.state, 'undo_state', r.undo_state, 'failure_reason', r.failure_reason,
                    'triggered_by', r.triggered_by,
                    'created_at', r.created_at, 'started_at', r.started_at, 'finished_at', r.finished_at));
    END IF;
    RETURN NULL;
END;
$function$;

CREATE TRIGGER trg_runs_pipeline_insert_capture AFTER INSERT ON runs
    FOR EACH ROW WHEN (NEW.kind = 'pipeline') EXECUTE FUNCTION capture_pipeline_run();
CREATE TRIGGER trg_runs_pipeline_update_capture AFTER UPDATE ON runs
    FOR EACH ROW WHEN (NEW.kind = 'pipeline' AND (NEW.state <> OLD.state OR NEW.undo_state IS DISTINCT FROM OLD.undo_state))
    EXECUTE FUNCTION capture_pipeline_run();
CREATE TRIGGER trg_runs_pipeline_delete_capture AFTER DELETE ON runs
    FOR EACH ROW WHEN (OLD.kind = 'pipeline') EXECUTE FUNCTION capture_pipeline_run();

CREATE OR REPLACE FUNCTION capture_pipeline_step_run()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_run.state_changed', 'pipeline_step_run', n.id::text,
               jsonb_build_object(
                   'step_run_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'pipeline_id', w.definition_id, 'project_id', w.project_id,
                   'step_ref', n.step_ref, 'state', n.status, 'attempt', n.attempt,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        LEFT JOIN runs w ON w.id = n.pipeline_run_id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               CASE TG_OP WHEN 'INSERT' THEN 'pipeline_step_run.created' ELSE 'pipeline_step_run.deleted' END,
               'pipeline_step_run', n.id::text,
               jsonb_build_object(
                   'step_run_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'pipeline_id', w.definition_id, 'project_id', w.project_id,
                   'step_ref', n.step_ref, 'state', n.status, 'attempt', n.attempt,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        LEFT JOIN runs w ON w.id = n.pipeline_run_id;
    END IF;
    RETURN NULL;
END;
$function$;

CREATE OR REPLACE FUNCTION capture_pipeline_step_approval()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_approval.state_changed', 'pipeline_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'step_run_id', n.pipeline_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        LEFT JOIN runs w ON w.id = n.pipeline_run_id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_approval.created', 'pipeline_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'step_run_id', n.pipeline_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        LEFT JOIN runs w ON w.id = n.pipeline_run_id;
    END IF;
    RETURN NULL;
END;
$function$;
