-- An engine sends a call to the gateway that holds a worker's stream through the worker_tasks row:
-- the row names the gateway, the gateway claims it and stamps delivered_at, and the answer is
-- written back to it. internal/workers/README.md holds the contract, specs/gatewayroute the model.

-- What a worker said when it connected, so an engine in another process can choose one. gateway_id
-- names the gateway that delivers to it. It is null while no gateway delivers for the worker, and
-- then no other process may send it a task.
ALTER TABLE workers ADD COLUMN gateway_id text;
ALTER TABLE workers ADD COLUMN queues text[] DEFAULT '{}' NOT NULL;
ALTER TABLE workers ADD COLUMN job_slugs text[] DEFAULT '{}' NOT NULL;
ALTER TABLE workers ADD COLUMN slots_total integer DEFAULT 0 NOT NULL;

-- engine_id is the engine that waits for the answer in another process, null when the engine and
-- the gateway are one process. call is what a gateway needs to build the assignment and cannot
-- read from the run or its job.
ALTER TABLE worker_tasks
    ADD COLUMN gateway_id text,
    ADD COLUMN engine_id text,
    ADD COLUMN call jsonb,
    ADD COLUMN delivered_at timestamp with time zone,
    ADD COLUMN declined_at timestamp with time zone,
    ADD COLUMN cancel_requested_at timestamp with time zone;

-- A row is updated two to four times within seconds of its insert.
ALTER TABLE worker_tasks SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);

-- What a gateway still has to do: the tasks to claim and the cancels to pass on. delivered_at is
-- left out on purpose: a column an index names, in its predicate too, makes the update that
-- changes it write every index, and the claim changes nothing else.
-- tenant-index: queue-scan
-- safety-ok: no released process runs on the v2 schema, so the build holds up no writer
CREATE INDEX idx_worker_tasks_gateway ON worker_tasks (gateway_id)
    WHERE engine_id IS NOT NULL AND (status = 'assigned' OR cancel_requested_at IS NOT NULL);
