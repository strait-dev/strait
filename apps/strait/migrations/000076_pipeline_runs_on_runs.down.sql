ALTER TABLE runs
    DROP CONSTRAINT runs_pipeline_check,
    DROP CONSTRAINT runs_undo_state_check,
    DROP COLUMN undo_state,
    DROP COLUMN expected_completion_at,
    DROP COLUMN pipeline_snapshot_id,
    DROP COLUMN pipeline_version_id,
    DROP COLUMN max_parallel_steps,
    DROP COLUMN trace_context,
    ALTER COLUMN index_state SET EXPRESSION AS (
        CASE WHEN state IN ('queued', 'running') THEN 'active' ELSE state END);

ANALYZE runs;
