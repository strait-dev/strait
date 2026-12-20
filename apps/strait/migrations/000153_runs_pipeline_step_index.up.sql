-- The job runs of the steps of a pipeline run, also those of an attempt of a step that was retried: the step names only
-- the job run of its last attempt. Only a run that a step started is in it.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_pipeline_step
    ON runs (pipeline_step_run_id) WHERE pipeline_step_run_id IS NOT NULL;
