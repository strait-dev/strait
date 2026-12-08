-- A workflow run that a finished job run chained to exists once per source run. The chain relay and
-- the process that ended the run can both reach the start, so the database refuses the second run.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_workflow_runs_chain_source
    ON workflow_runs (project_id, workflow_id, (tags ->> 'source_run_id'))
    WHERE triggered_by IN ('job_completion', 'job_failure');
