-- A worker id is global, so the index on the worker serves the tasks of a worker and the cascade of
-- deleting one without the project column. This one was written on every insert and status change
-- of a task and was never scanned.
DROP INDEX CONCURRENTLY IF EXISTS idx_worker_tasks_project_worker;
