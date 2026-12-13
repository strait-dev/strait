-- When a recovery claim moved the task to finalizing. A claim whose client gave up after the server
-- committed leaves the task finalizing with no one to finish it, so the claim also takes a task
-- whose finalizing_at is older than the lease. A task finalizing with no time is as old as its
-- result.
ALTER TABLE worker_tasks ADD COLUMN finalizing_at timestamp with time zone;
