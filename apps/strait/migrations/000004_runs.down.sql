-- Reverses 000004_runs.up.sql.
DROP TABLE IF EXISTS
    workers,
    worker_tasks,
    strait_pgque_routes,
    strait_pgque_ready_events,
    run_state,
    run_resource_snapshots,
    run_outputs,
    run_iterations,
    run_events,
    run_checkpoints,
    run_slots,
    run_attempts,
    runs,
    outbox_claims,
    outbox_batches,
    job_run_idempotency,
    idempotency_keys,
    enqueue_outbox_history,
    enqueue_outbox,
    debounce_pending,
    batch_operations,
    batch_buffer;
DROP FUNCTION IF EXISTS touch_run_updated_at();
DROP FUNCTION IF EXISTS outbox_claim_sync_on_insert();
DROP FUNCTION IF EXISTS notify_queue_wake_update_stmt();
DROP FUNCTION IF EXISTS notify_queue_wake_insert_stmt();
