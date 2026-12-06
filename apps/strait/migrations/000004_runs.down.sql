-- Reverses 000004_runs.up.sql.
DROP VIEW IF EXISTS job_run_read_state;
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
    queue_entries,
    queue_batches,
    queue_batch_ticks,
    queue_batch_seal_state,
    outbox_claims,
    outbox_batches,
    job_runs_history,
    job_runs,
    job_run_visibility_events,
    job_run_terminal_state,
    job_run_state,
    job_run_ready_events,
    job_run_queue,
    job_run_priority_events,
    job_run_lifecycle_events,
    job_run_idempotency,
    job_run_heartbeats,
    job_run_cache_versions,
    job_run_active_claims,
    job_retries,
    job_active_counts,
    idempotency_keys,
    enqueue_outbox_history,
    enqueue_outbox,
    dlq_counts,
    debounce_pending,
    batch_operations,
    batch_buffer;
DROP FUNCTION IF EXISTS trg_job_runs_sync_claim_queue();
DROP FUNCTION IF EXISTS sync_job_run_state_from_job_runs();
DROP FUNCTION IF EXISTS strait_run_retry_blocked(text);
DROP FUNCTION IF EXISTS strait_next_run_cache_version(text);
DROP FUNCTION IF EXISTS seed_job_config_on_insert();
DROP FUNCTION IF EXISTS queue_entry_sync_on_queued_status();
DROP FUNCTION IF EXISTS queue_entry_ack_on_run_status();
DROP FUNCTION IF EXISTS outbox_claim_sync_on_insert();
DROP FUNCTION IF EXISTS notify_queue_wake_update_stmt();
DROP FUNCTION IF EXISTS notify_queue_wake_insert_stmt();
DROP FUNCTION IF EXISTS notify_queue_entries_claimable_update_stmt();
DROP FUNCTION IF EXISTS notify_queue_entries_claimable_insert_stmt();
DROP FUNCTION IF EXISTS job_active_counts_apply();
DROP FUNCTION IF EXISTS dlq_counts_apply();
DROP FUNCTION IF EXISTS cleanup_terminal_run_ephemeral_queue();
DROP SEQUENCE IF EXISTS queue_batch_id_seq;
DROP SEQUENCE IF EXISTS job_run_cache_version_seq;
