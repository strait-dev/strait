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
