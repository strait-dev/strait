CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_worker_tasks_project_worker ON worker_tasks USING btree (project_id, worker_id, status);
