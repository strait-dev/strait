-- One pipeline run for each finished job run that starts the pipeline.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_pipeline_chain_source
    ON runs (project_id, definition_id, (tags ->> 'source_run_id'))
    WHERE kind = 'pipeline' AND triggered_by IN ('job_completion', 'job_failure');
