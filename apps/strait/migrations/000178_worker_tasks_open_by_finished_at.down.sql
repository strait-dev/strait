CREATE INDEX idx_worker_tasks_open_run_owner ON worker_tasks (worker_id, project_id, run_id, assigned_at DESC)
    WHERE status = ANY (ARRAY['assigned'::text, 'accepted'::text]);
CREATE INDEX idx_worker_tasks_worker ON worker_tasks (worker_id, status);
CREATE INDEX idx_worker_tasks_gateway ON worker_tasks (gateway_id)
    WHERE engine_id IS NOT NULL AND (status = 'assigned' OR cancel_requested_at IS NOT NULL);

DROP INDEX idx_worker_tasks_gateway_todo;
DROP INDEX idx_worker_tasks_worker_assigned;
DROP INDEX idx_worker_tasks_open;

ALTER TABLE worker_tasks SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.02, autovacuum_analyze_scale_factor = 0.02);
