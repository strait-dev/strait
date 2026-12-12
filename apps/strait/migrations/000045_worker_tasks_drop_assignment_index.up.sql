-- Written on the insert and on each of the two status changes of a task, which are non-HOT
-- updates, and read by nothing the primary key cannot answer. Every lookup by task id also reads
-- the timestamps of the row, so this index never served one alone.
DROP INDEX CONCURRENTLY IF EXISTS idx_worker_tasks_assignment;
