-- A pipeline version is one document that never changes: the settings, the steps and their edges. A run
-- reads the version it is pinned to, so the copy of the definition made for a run (pipeline_snapshots),
-- the step rows of a version and the live step rows all go.
--   step_overrides   the steps a trigger turned off, on the run. Null for a run that overrides none.
--   draft_*          the edit of a pipeline that is not yet a version.
SELECT set_config('app.platform_scope', 'on', true);

ALTER TABLE pipelines
    ADD COLUMN cron_overlap_policy text DEFAULT 'allow' NOT NULL,
    ADD COLUMN draft_definition jsonb,
    ADD COLUMN draft_base_version integer,
    ADD COLUMN draft_updated_by text,
    ADD COLUMN draft_updated_at timestamp with time zone;
UPDATE pipelines SET cron_overlap_policy = 'skip' WHERE skip_if_running;
-- safety-ok: pipelines is a small table, and no deployed database has one
ALTER TABLE pipelines
    DROP COLUMN skip_if_running,
    ADD CONSTRAINT pipelines_cron_overlap_policy_check CHECK (cron_overlap_policy IN ('allow', 'skip', 'cancel_running')),
    ADD CONSTRAINT pipelines_draft_check CHECK (
        (draft_definition IS NULL) = (draft_base_version IS NULL) AND (draft_definition IS NULL) = (draft_updated_at IS NULL));

ALTER TABLE pipeline_versions ADD COLUMN definition jsonb;
UPDATE pipeline_versions v SET definition = jsonb_build_object(
    'name', v.name, 'slug', v.slug, 'description', COALESCE(v.description, ''), 'enabled', v.enabled,
    'timeout_secs', v.timeout_secs, 'max_concurrent_runs', v.max_concurrent_runs,
    'max_parallel_steps', v.max_parallel_steps, 'cron', COALESCE(v.cron, ''),
    'cron_timezone', COALESCE(v.cron_timezone, ''),
    'cron_overlap_policy', CASE WHEN v.skip_if_running THEN 'skip' ELSE 'allow' END,
    'undo_on_failure', v.undo_on_failure,
    'steps', COALESCE((
        SELECT jsonb_agg((
                   SELECT jsonb_object_agg(f.key, f.value)
                   FROM jsonb_each(to_jsonb(s) - 'pipeline_version_id' - 'pipeline_step_id'
                                   || jsonb_build_object('id', s.pipeline_step_id, 'pipeline_id', v.pipeline_id)) f
                   WHERE f.value <> 'null'::jsonb) ORDER BY s.created_at, s.step_ref)
        FROM pipeline_version_steps s WHERE s.pipeline_version_id = v.id), '[]'::jsonb));
-- safety-ok: no deployed database has a pipeline, and the version document holds each of these values
ALTER TABLE pipeline_versions
    ALTER COLUMN definition SET NOT NULL,
    DROP COLUMN name, DROP COLUMN slug, DROP COLUMN description, DROP COLUMN enabled,
    DROP COLUMN timeout_secs, DROP COLUMN max_concurrent_runs, DROP COLUMN max_parallel_steps,
    DROP COLUMN cron, DROP COLUMN cron_timezone, DROP COLUMN skip_if_running;

-- safety-ok: the view comes back below, in the same transaction
DROP VIEW pipeline_runs;

-- The list of pipeline runs reads this for each row. A column beside the document spares it the document.
-- safety-ok: the column comes back in the same statement, made from the document
ALTER TABLE pipeline_versions
    DROP COLUMN undo_on_failure;
-- safety-ok: no deployed database has a pipeline, so the rewrite takes no time
ALTER TABLE pipeline_versions
    ADD COLUMN undo_on_failure boolean NOT NULL
        GENERATED ALWAYS AS (COALESCE((definition ->> 'undo_on_failure')::boolean, false)) STORED;

CREATE FUNCTION keep_pipeline_version()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        RAISE EXCEPTION 'pipeline version % never changes', OLD.id USING ERRCODE = 'restrict_violation';
    END IF;
    -- The delete of a pipeline takes its versions along after its own row is gone.
    IF EXISTS (
        SELECT 1 FROM pipelines w JOIN projects p ON p.id = w.project_id
        WHERE w.id = OLD.pipeline_id AND p.deleted_at IS NULL) THEN
        RAISE EXCEPTION 'pipeline version % is kept as long as its pipeline', OLD.id USING ERRCODE = 'restrict_violation';
    END IF;
    RETURN OLD;
END;
$function$;
CREATE TRIGGER pipeline_versions_never_change BEFORE UPDATE OR DELETE ON pipeline_versions
    FOR EACH ROW EXECUTE FUNCTION keep_pipeline_version();

-- safety-ok: the steps are in the version documents
DROP TABLE pipeline_version_steps;
-- safety-ok: the steps are in the version documents
DROP TABLE pipeline_steps;
-- safety-ok: a run reads its version
DROP TABLE pipeline_snapshots;

-- safety-ok: no deployed database has a pipeline run
ALTER TABLE runs
    DROP COLUMN pipeline_snapshot_id,
    ADD COLUMN step_overrides jsonb;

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
       r.step_overrides,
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
