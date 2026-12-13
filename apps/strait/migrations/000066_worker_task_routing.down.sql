DROP INDEX idx_worker_tasks_gateway;

ALTER TABLE worker_tasks RESET (fillfactor, autovacuum_vacuum_scale_factor, autovacuum_analyze_scale_factor);

ALTER TABLE worker_tasks
    DROP COLUMN cancel_requested_at,
    DROP COLUMN declined_at,
    DROP COLUMN delivered_at,
    DROP COLUMN call,
    DROP COLUMN engine_id,
    DROP COLUMN gateway_id;

ALTER TABLE workers
    DROP COLUMN slots_total,
    DROP COLUMN job_slugs,
    DROP COLUMN queues,
    DROP COLUMN gateway_id;
