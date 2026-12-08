CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_worker_tasks_assignment ON worker_tasks USING btree (id, worker_id, project_id, run_id, attempt, status);
