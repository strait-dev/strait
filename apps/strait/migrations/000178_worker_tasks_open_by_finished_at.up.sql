-- A worker task changes status three times: acknowledged, answered, closed. Three indexes named status, in
-- a key or a predicate, so each of the three wrote an entry in every index of the table. What their
-- readers ask is whether the task is open, and finished_at says that and changes once, when the task is
-- closed. With no index on status, the acknowledgement and the answer are HOT.

-- An answer that came after its task was closed opens the task again. It used to leave finished_at set.
UPDATE worker_tasks SET finished_at = NULL
WHERE status IN ('result_received', 'finalizing') AND finished_at IS NOT NULL;

-- A HOT update needs room on the page of the row, and a full page of tasks is updated within seconds.
ALTER TABLE worker_tasks SET (fillfactor = 50);

-- The open tasks: of a worker, of a run on a worker, and all of them for the sweeps.
-- safety-ok: no released process runs on the v2 schema, so the build holds up no writer. A worker id is global
CREATE INDEX idx_worker_tasks_open ON worker_tasks (worker_id, project_id, run_id, assigned_at DESC)
    WHERE finished_at IS NULL;

-- The history of a worker, newest first, and the cascade of deleting one.
-- safety-ok: no released process runs on the v2 schema, so the build holds up no writer. A worker id is global
CREATE INDEX idx_worker_tasks_worker_assigned ON worker_tasks (worker_id, assigned_at DESC, id DESC);

-- What a gateway still has to do: the tasks to claim and the cancels to pass on. It names delivered_at,
-- so a claim writes every index once. The acknowledgement and the answer that follow then write none.
-- tenant-index: queue-scan
-- safety-ok: no released process runs on the v2 schema, so the build holds up no writer
CREATE INDEX idx_worker_tasks_gateway_todo ON worker_tasks (gateway_id)
    WHERE engine_id IS NOT NULL AND ((delivered_at IS NULL AND finished_at IS NULL) OR cancel_requested_at IS NOT NULL);

-- safety-ok: no released process runs on the v2 schema, so the lock holds up no writer
DROP INDEX idx_worker_tasks_open_run_owner;
-- safety-ok: no released process runs on the v2 schema, so the lock holds up no writer
DROP INDEX idx_worker_tasks_worker;
-- safety-ok: no released process runs on the v2 schema, so the lock holds up no writer
DROP INDEX idx_worker_tasks_gateway;
