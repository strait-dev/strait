CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_step_runs_workflow_run_status ON workflow_step_runs USING btree (workflow_run_id, status);
