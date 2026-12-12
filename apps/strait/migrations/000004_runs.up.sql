-- Runs, their attempts, slots and timeline, the enqueue outbox, PgQue routing, and workers.

CREATE SEQUENCE outbox_batches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE FUNCTION outbox_claim_sync_on_insert() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NEW.consumed_at IS NULL THEN
    INSERT INTO outbox_claims (outbox_id, status, created_at, updated_at)
    VALUES (NEW.id, 'ready', COALESCE(NEW.created_at, NOW()), NOW())
    ON CONFLICT (outbox_id) DO NOTHING;
  END IF;

  RETURN NEW;
END;
$$;

CREATE TABLE batch_buffer (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    batch_key text DEFAULT ''::text NOT NULL,
    payload jsonb NOT NULL,
    tags jsonb,
    priority integer DEFAULT 0 NOT NULL,
    triggered_by text DEFAULT 'api'::text NOT NULL,
    created_by text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE batch_operations (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    job_id uuid NOT NULL,
    item_count integer NOT NULL,
    created_count integer DEFAULT 0 NOT NULL,
    created_by text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone
);

CREATE TABLE debounce_pending (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    debounce_key text DEFAULT ''::text NOT NULL,
    payload jsonb,
    tags jsonb,
    priority integer DEFAULT 0 NOT NULL,
    concurrency_key text,
    ttl_secs integer,
    triggered_by text DEFAULT 'api'::text NOT NULL,
    created_by text,
    fire_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE enqueue_outbox (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    job_id uuid NOT NULL,
    payload jsonb,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    idempotency_key text,
    scheduled_at timestamp with time zone,
    priority integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    consumed_at timestamp with time zone,
    error text,
    retry_of_outbox_id uuid
);

CREATE TABLE enqueue_outbox_history (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    job_id uuid NOT NULL,
    payload jsonb,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    idempotency_key text,
    scheduled_at timestamp with time zone,
    priority integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    consumed_at timestamp with time zone DEFAULT now() NOT NULL,
    error text,
    retry_of_outbox_id uuid,
    archived_at timestamp with time zone DEFAULT now() NOT NULL
)
PARTITION BY RANGE (consumed_at);

CREATE TABLE enqueue_outbox_history_default PARTITION OF enqueue_outbox_history DEFAULT
WITH (fillfactor=100, autovacuum_vacuum_scale_factor=0.1);

CREATE TABLE idempotency_keys (
    project_id uuid NOT NULL,
    key text NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    response_status integer,
    response_body jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone DEFAULT (now() + '24:00:00'::interval) NOT NULL,
    response_headers jsonb,
    CONSTRAINT idempotency_keys_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'completed'::text])))
);

-- One row per idempotency key of a job or workflow: the run that a repeat of
-- the key answers with.
CREATE TABLE trigger_keys (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    scope_kind text NOT NULL,
    scope_id uuid NOT NULL,
    key text NOT NULL,
    run_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    CONSTRAINT trigger_keys_scope_kind_check CHECK (scope_kind IN ('job', 'workflow'))
);

CREATE TABLE outbox_batches (
    id bigint NOT NULL,
    sealed_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE outbox_claims (
    outbox_id uuid NOT NULL,
    batch_id bigint,
    status text DEFAULT 'ready'::text NOT NULL,
    lease_owner text,
    lease_expires_at timestamp with time zone,
    claimed_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT outbox_claims_status_check CHECK ((status = ANY (ARRAY['ready'::text, 'leased'::text, 'acked'::text])))
);

CREATE TABLE run_checkpoints (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    sequence integer NOT NULL,
    source text DEFAULT 'auto'::text NOT NULL,
    state jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE run_iterations (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    iteration integer NOT NULL,
    description text,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE run_outputs (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    output_key text NOT NULL,
    schema jsonb,
    value jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE run_resource_snapshots (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    cpu_percent double precision DEFAULT 0 NOT NULL,
    memory_mb double precision DEFAULT 0 NOT NULL,
    memory_limit_mb double precision DEFAULT 0 NOT NULL,
    network_rx_bytes bigint DEFAULT 0 NOT NULL,
    network_tx_bytes bigint DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE run_state (
    run_id uuid NOT NULL,
    state_key text NOT NULL,
    value jsonb NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT run_state_state_key_check CHECK ((length(state_key) <= 256))
);

CREATE TABLE strait_pgque_ready_events (
    run_id uuid NOT NULL,
    ready_generation bigint NOT NULL,
    emitted_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE strait_pgque_routes (
    route_key text NOT NULL,
    queue_name text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE worker_tasks (
    id uuid DEFAULT uuidv7() NOT NULL,
    worker_id text NOT NULL,
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    status text DEFAULT 'assigned'::text NOT NULL,
    assigned_at timestamp with time zone DEFAULT now() NOT NULL,
    accepted_at timestamp with time zone,
    finished_at timestamp with time zone,
    attempt integer DEFAULT 1 NOT NULL,
    result_status text,
    result_output jsonb,
    result_error text,
    result_duration_ms bigint,
    result_received_at timestamp with time zone,
    CONSTRAINT worker_tasks_status_check CHECK ((status = ANY (ARRAY['assigned'::text, 'accepted'::text, 'result_received'::text, 'finalizing'::text, 'completed'::text, 'failed'::text])))
);

CREATE TABLE workers (
    id text NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    queue_name text DEFAULT 'default'::text NOT NULL,
    hostname text DEFAULT ''::text NOT NULL,
    version text DEFAULT ''::text NOT NULL,
    status text DEFAULT 'active'::text NOT NULL,
    last_seen_at timestamp with time zone DEFAULT now() NOT NULL,
    registered_at timestamp with time zone DEFAULT now() NOT NULL,
    stream_lease_expires_at timestamp with time zone,
    CONSTRAINT workers_status_check CHECK ((status = ANY (ARRAY['active'::text, 'draining'::text, 'offline'::text])))
);

DO $$
DECLARE
    start_date DATE;
    end_date DATE;
    partition_name TEXT;
BEGIN
    FOR i IN 0..3 LOOP
        start_date := DATE_TRUNC('month', CURRENT_DATE) + (i || ' months')::INTERVAL;
        end_date := start_date + '1 month'::INTERVAL;
        partition_name := 'enqueue_outbox_history_p' || TO_CHAR(start_date, 'YYYY_MM');
        EXECUTE format(
            'CREATE TABLE %I PARTITION OF enqueue_outbox_history FOR VALUES FROM (%L) TO (%L)',
            partition_name, start_date, end_date
        );
    END LOOP;
END $$;

ALTER SEQUENCE outbox_batches_id_seq OWNED BY outbox_batches.id;

ALTER TABLE ONLY outbox_batches ALTER COLUMN id SET DEFAULT nextval('outbox_batches_id_seq'::regclass);

ALTER TABLE ONLY batch_buffer
    ADD CONSTRAINT batch_buffer_pkey PRIMARY KEY (id);

ALTER TABLE ONLY batch_operations
    ADD CONSTRAINT batch_operations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY debounce_pending
    ADD CONSTRAINT debounce_pending_job_id_debounce_key_key UNIQUE (job_id, debounce_key);

ALTER TABLE ONLY debounce_pending
    ADD CONSTRAINT debounce_pending_pkey PRIMARY KEY (id);

ALTER TABLE ONLY enqueue_outbox_history
    ADD CONSTRAINT enqueue_outbox_history_pkey PRIMARY KEY (id, consumed_at);

ALTER TABLE ONLY enqueue_outbox_history_default
    ADD CONSTRAINT enqueue_outbox_history_default_pkey PRIMARY KEY (id, consumed_at);

ALTER TABLE ONLY enqueue_outbox
    ADD CONSTRAINT enqueue_outbox_pkey PRIMARY KEY (id);

ALTER TABLE ONLY idempotency_keys
    ADD CONSTRAINT idempotency_keys_pkey PRIMARY KEY (project_id, key);

ALTER TABLE ONLY trigger_keys
    ADD CONSTRAINT trigger_keys_pkey PRIMARY KEY (id);

ALTER TABLE ONLY trigger_keys
    ADD CONSTRAINT trigger_keys_key_unique UNIQUE NULLS NOT DISTINCT (project_id, scope_kind, scope_id, key, environment_id);

ALTER TABLE ONLY outbox_batches
    ADD CONSTRAINT outbox_batches_pkey PRIMARY KEY (id);

ALTER TABLE ONLY outbox_claims
    ADD CONSTRAINT outbox_claims_pkey PRIMARY KEY (outbox_id);

ALTER TABLE ONLY run_checkpoints
    ADD CONSTRAINT run_checkpoints_pkey PRIMARY KEY (id);

ALTER TABLE ONLY run_checkpoints
    ADD CONSTRAINT run_checkpoints_run_id_sequence_key UNIQUE (run_id, sequence);

ALTER TABLE ONLY run_iterations
    ADD CONSTRAINT run_iterations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY run_outputs
    ADD CONSTRAINT run_outputs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY run_outputs
    ADD CONSTRAINT run_outputs_run_id_output_key_key UNIQUE (run_id, output_key);

ALTER TABLE ONLY run_resource_snapshots
    ADD CONSTRAINT run_resource_snapshots_pkey PRIMARY KEY (id);

ALTER TABLE ONLY run_state
    ADD CONSTRAINT run_state_pkey PRIMARY KEY (run_id, state_key);

ALTER TABLE ONLY strait_pgque_ready_events
    ADD CONSTRAINT strait_pgque_ready_events_pkey PRIMARY KEY (run_id, ready_generation);

ALTER TABLE ONLY strait_pgque_routes
    ADD CONSTRAINT strait_pgque_routes_pkey PRIMARY KEY (route_key);

ALTER TABLE ONLY strait_pgque_routes
    ADD CONSTRAINT strait_pgque_routes_queue_name_key UNIQUE (queue_name);

ALTER TABLE ONLY worker_tasks
    ADD CONSTRAINT worker_tasks_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workers
    ADD CONSTRAINT workers_pkey PRIMARY KEY (project_id, id);

CREATE INDEX idx_outbox_history_consumed_at ON ONLY enqueue_outbox_history USING btree (consumed_at);

CREATE INDEX enqueue_outbox_history_default_consumed_at_idx ON enqueue_outbox_history_default USING btree (consumed_at);

CREATE INDEX idx_outbox_history_project ON ONLY enqueue_outbox_history USING btree (project_id, consumed_at DESC);

CREATE INDEX enqueue_outbox_history_default_project_id_consumed_at_idx ON enqueue_outbox_history_default USING btree (project_id, consumed_at DESC);

CREATE INDEX idx_outbox_history_quarantined ON ONLY enqueue_outbox_history USING btree (project_id, consumed_at DESC) WHERE ((error IS NOT NULL) AND (error <> ''::text));

CREATE INDEX enqueue_outbox_history_default_project_id_consumed_at_idx1 ON enqueue_outbox_history_default USING btree (project_id, consumed_at DESC) WHERE ((error IS NOT NULL) AND (error <> ''::text));

CREATE INDEX idx_batch_buffer_created ON batch_buffer USING btree (created_at);

CREATE INDEX idx_batch_buffer_job_key ON batch_buffer USING btree (job_id, batch_key);

CREATE INDEX idx_batch_operations_project ON batch_operations USING btree (project_id, created_at DESC);

CREATE INDEX idx_batch_operations_environment ON batch_operations USING btree (project_id, environment_id, created_at DESC) WHERE (environment_id IS NOT NULL);

CREATE INDEX idx_debounce_pending_fire ON debounce_pending USING btree (fire_at);

CREATE INDEX idx_enqueue_outbox_quarantined ON enqueue_outbox USING btree (project_id, consumed_at DESC, id DESC) WHERE ((consumed_at IS NOT NULL) AND (error IS NOT NULL) AND (error <> ''::text));

CREATE UNIQUE INDEX idx_enqueue_outbox_retry_of_active ON enqueue_outbox USING btree (retry_of_outbox_id) WHERE ((retry_of_outbox_id IS NOT NULL) AND (consumed_at IS NULL));

CREATE INDEX idx_enqueue_outbox_unconsumed ON enqueue_outbox USING btree (created_at) WHERE (consumed_at IS NULL);

-- tenant-index: queue-scan
CREATE INDEX idx_trigger_keys_expires ON trigger_keys USING btree (expires_at);

CREATE INDEX idx_idempotency_keys_expires ON idempotency_keys USING btree (expires_at) WHERE (expires_at IS NOT NULL);

CREATE INDEX idx_outbox_claims_acked_updated ON outbox_claims USING btree (updated_at, outbox_id) WHERE (status = 'acked'::text);

CREATE INDEX idx_outbox_claims_lease_expiry ON outbox_claims USING btree (lease_expires_at) WHERE (status = 'leased'::text);

CREATE INDEX idx_outbox_claims_ready_created ON outbox_claims USING btree (created_at, outbox_id) WHERE (status = 'ready'::text);

CREATE INDEX idx_run_checkpoints_run_id_sequence ON run_checkpoints USING btree (run_id, sequence DESC);

CREATE INDEX idx_run_iterations_run_id ON run_iterations USING btree (run_id);

CREATE INDEX idx_run_outputs_run_id ON run_outputs USING btree (run_id);

CREATE INDEX idx_run_resource_snapshots_run ON run_resource_snapshots USING btree (run_id, created_at);

CREATE INDEX idx_worker_tasks_assignment ON worker_tasks USING btree (id, worker_id, project_id, run_id, attempt, status);

CREATE INDEX idx_worker_tasks_open_run_owner ON worker_tasks USING btree (worker_id, project_id, run_id, assigned_at DESC) WHERE (status = ANY (ARRAY['assigned'::text, 'accepted'::text]));

CREATE INDEX idx_worker_tasks_project_worker ON worker_tasks USING btree (project_id, worker_id, status);

CREATE INDEX idx_worker_tasks_run ON worker_tasks USING btree (run_id);

CREATE INDEX idx_worker_tasks_worker ON worker_tasks USING btree (worker_id, status);

CREATE INDEX idx_workers_last_seen ON workers USING btree (last_seen_at);

CREATE INDEX idx_workers_project_queue ON workers USING btree (project_id, environment_id, queue_name, status);

CREATE INDEX idx_workers_stream_lease_expires_at ON workers USING btree (stream_lease_expires_at);

ALTER INDEX idx_outbox_history_consumed_at ATTACH PARTITION enqueue_outbox_history_default_consumed_at_idx;

ALTER INDEX enqueue_outbox_history_pkey ATTACH PARTITION enqueue_outbox_history_default_pkey;

ALTER INDEX idx_outbox_history_project ATTACH PARTITION enqueue_outbox_history_default_project_id_consumed_at_idx;

ALTER INDEX idx_outbox_history_quarantined ATTACH PARTITION enqueue_outbox_history_default_project_id_consumed_at_idx1;

DO $$
DECLARE
    start_date DATE;
    end_date DATE;
    partition_name TEXT;
BEGIN
    FOR i IN 0..3 LOOP
        start_date := DATE_TRUNC('month', CURRENT_DATE) + (i || ' months')::INTERVAL;
        end_date := start_date + '1 month'::INTERVAL;
        partition_name := 'enqueue_outbox_history_p' || TO_CHAR(start_date, 'YYYY_MM');
        EXECUTE format(
            'ALTER TABLE %1$I ADD CONSTRAINT %2$I PRIMARY KEY (id, consumed_at)',
            partition_name, partition_name || '_pkey'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (consumed_at)',
            partition_name, partition_name || '_consumed_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (project_id, consumed_at DESC)',
            partition_name, partition_name || '_project_id_consumed_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (project_id, consumed_at DESC) WHERE ((error IS NOT NULL) AND (error <> ''''::text))',
            partition_name, partition_name || '_project_id_consumed_at_idx1'
        );
        EXECUTE format(
            'ALTER INDEX idx_outbox_history_consumed_at ATTACH PARTITION %2$I',
            partition_name, partition_name || '_consumed_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX enqueue_outbox_history_pkey ATTACH PARTITION %2$I',
            partition_name, partition_name || '_pkey'
        );
        EXECUTE format(
            'ALTER INDEX idx_outbox_history_project ATTACH PARTITION %2$I',
            partition_name, partition_name || '_project_id_consumed_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_outbox_history_quarantined ATTACH PARTITION %2$I',
            partition_name, partition_name || '_project_id_consumed_at_idx1'
        );
    END LOOP;
END $$;

CREATE TRIGGER trg_outbox_claim_sync_on_insert AFTER INSERT ON enqueue_outbox FOR EACH ROW EXECUTE FUNCTION outbox_claim_sync_on_insert();

ALTER TABLE ONLY batch_buffer
    ADD CONSTRAINT batch_buffer_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY batch_operations
    ADD CONSTRAINT batch_operations_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id);

ALTER TABLE ONLY debounce_pending
    ADD CONSTRAINT debounce_pending_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY outbox_claims
    ADD CONSTRAINT outbox_claims_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES outbox_batches(id) ON DELETE SET NULL;

ALTER TABLE ONLY worker_tasks
    ADD CONSTRAINT worker_tasks_worker_project_fkey FOREIGN KEY (project_id, worker_id) REFERENCES workers(project_id, id) ON DELETE CASCADE;

-- The engine sweep drops rows by age.
CREATE INDEX idx_strait_pgque_ready_events_emitted ON strait_pgque_ready_events USING btree (emitted_at);

COMMENT ON TABLE strait_pgque_ready_events IS 'Records pgque ready emits by run generation so the claim reconciler can repair stranded runs without repeatedly duplicating backlog events.';

COMMENT ON TABLE strait_pgque_routes IS 'Maps Strait queue routes to PgQue physical queue names. PgQue stores ready events; Strait owns run state and execution ownership.';

-- One row per run, of every kind. A state move is a compare-and-set update of this row, and the
-- queue is the queued rows plus PgQue's ready events. The same statement as each move writes
-- the run's timeline row and its outbox event (internal/store, run move SQL), keeps run_slots
-- in step and closes the open attempt.
CREATE TABLE runs (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    kind text DEFAULT 'job'::text NOT NULL,
    definition_id uuid,
    version_id uuid,
    job_version integer DEFAULT 1 NOT NULL,
    state text DEFAULT 'queued'::text NOT NULL,
    failure_reason text,
    attempt integer DEFAULT 1 NOT NULL,
    max_attempts integer DEFAULT 1 NOT NULL,
    -- Attempt timeout this run has in place of its job's, from its trigger or its workflow
    -- step. 0 means the job's.
    timeout_secs_override integer DEFAULT 0 NOT NULL,
    queue_name text DEFAULT 'default'::text NOT NULL,
    priority integer DEFAULT 0 NOT NULL,
    concurrency_key text,
    dispatch_mode text DEFAULT 'http'::text NOT NULL,
    payload jsonb,
    result jsonb,
    error text,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    tags jsonb DEFAULT '{}'::jsonb NOT NULL,
    debug_mode boolean DEFAULT false NOT NULL,
    dispatch_trace jsonb,
    parent_run_id uuid,
    root_run_id uuid,
    workflow_step_run_id uuid,
    replay_of_run_id uuid,
    continued_from_run_id uuid,
    lineage_depth integer DEFAULT 0 NOT NULL,
    triggered_by text DEFAULT 'manual'::text NOT NULL,
    created_by text,
    batch_id uuid,
    is_rollback boolean DEFAULT false NOT NULL,
    idempotency_key text,
    scheduled_at timestamp with time zone,
    queued_at timestamp with time zone,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    expires_at timestamp with time zone,
    -- End of the run timeout, which spans retries and waits. NULL means the run has none.
    deadline_at timestamp with time zone,
    next_retry_at timestamp with time zone,
    visible_until timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    -- Names the claim: every requeue raises it, a ready event carries it, and every write by the
    -- holder of a claim must match it.
    ready_generation bigint DEFAULT 1 NOT NULL,
    CONSTRAINT runs_pkey PRIMARY KEY (id),
    CONSTRAINT runs_kind_check CHECK ((kind = ANY (ARRAY['job'::text, 'workflow'::text, 'pipeline'::text, 'agent'::text, 'external'::text]))),
    CONSTRAINT runs_definition_check CHECK (((kind = 'external'::text) OR (definition_id IS NOT NULL))),
    CONSTRAINT runs_dispatch_mode_check CHECK ((dispatch_mode = ANY (ARRAY['http'::text, 'worker'::text]))),
    CONSTRAINT runs_state_check CHECK ((state = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text]))),
    CONSTRAINT runs_failure_reason_check CHECK ((failure_reason = ANY (ARRAY['job_error'::text, 'system_error'::text, 'crash'::text, 'non_retryable'::text, 'unreachable'::text, 'code_changed'::text]))),
    CONSTRAINT runs_failure_reason_state_check CHECK (((state = ANY (ARRAY['failed'::text, 'dead_letter'::text])) = (failure_reason IS NOT NULL))),
    CONSTRAINT runs_code_changed_check CHECK (((failure_reason <> 'code_changed'::text) OR (state = 'dead_letter'::text)))
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

CREATE INDEX idx_runs_project_created ON runs (project_id, created_at DESC);

CREATE INDEX idx_runs_project_state ON runs (project_id, state, created_at DESC);

-- tenant-index: definition-lookup
CREATE INDEX idx_runs_definition_created ON runs (definition_id, created_at DESC);

-- Every scan of the runs that are not final, by state or by state and job. Finished runs are not
-- in it, so it stays the size of the backlog however long history grows.
-- tenant-index: queue-scan
CREATE INDEX idx_runs_live ON runs (state, definition_id)
    WHERE state IN ('scheduled', 'queued', 'running', 'waiting', 'paused');

CREATE INDEX idx_runs_finished ON runs (project_id, finished_at)
    WHERE state IN ('completed', 'failed', 'timed_out', 'expired', 'canceled', 'dead_letter');

CREATE INDEX idx_runs_dead_letter ON runs (project_id, definition_id)
    WHERE state = 'dead_letter' AND visible_until IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_runs_due ON runs (scheduled_at) WHERE state = 'scheduled';

-- Retry releases (queued) and snooze wakes (waiting).
-- tenant-index: queue-scan
CREATE INDEX idx_runs_wake_due ON runs (state, next_retry_at)
    WHERE next_retry_at IS NOT NULL AND state IN ('queued', 'waiting');

-- tenant-index: queue-scan
CREATE INDEX idx_runs_expires ON runs (expires_at)
    WHERE expires_at IS NOT NULL AND state IN ('scheduled', 'queued');

-- tenant-index: queue-scan
CREATE INDEX idx_runs_deadline ON runs (deadline_at)
    WHERE deadline_at IS NOT NULL AND state IN ('queued', 'running', 'waiting', 'paused');

-- tenant-index: definition-lookup
CREATE INDEX idx_runs_idempotency ON runs (definition_id, idempotency_key)
    WHERE idempotency_key IS NOT NULL;

-- tenant-index: parent-lookup
CREATE INDEX idx_runs_parent ON runs (parent_run_id, created_at) WHERE parent_run_id IS NOT NULL;

-- tenant-index: parent-lookup
CREATE INDEX idx_runs_replay_of ON runs (replay_of_run_id) WHERE replay_of_run_id IS NOT NULL;

-- tenant-index: parent-lookup
CREATE INDEX idx_runs_continued_from ON runs (continued_from_run_id)
    WHERE continued_from_run_id IS NOT NULL;

-- tenant-index: parent-lookup
CREATE INDEX idx_runs_batch ON runs (batch_id) WHERE batch_id IS NOT NULL;

-- One try at running a run. A row is open (outcome NULL) while a claim holds the run. A claim's
-- lease is over when heartbeat_at is more than lease_duration old; the lost-worker reaper reads
-- both from the open rows. No expiry is stored and no index covers either column, so a heartbeat
-- stays a HOT update. Fill factor 45 leaves each page room for a second version of every row on
-- it, so the first heartbeats of fresh attempts are HOT too, without waiting for pruning.
CREATE TABLE run_attempts (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    attempt_number integer NOT NULL,
    claim_generation bigint NOT NULL,
    outcome text,
    target text,
    worker_id text,
    http_status integer,
    error text,
    duration_ms bigint,
    -- The lease the claim gave. NULL for a run that no claim moved into running.
    lease_duration interval,
    heartbeat_at timestamp with time zone,
    late_result jsonb,
    started_at timestamp with time zone DEFAULT now() NOT NULL,
    finished_at timestamp with time zone,
    CONSTRAINT run_attempts_pkey PRIMARY KEY (id),
    CONSTRAINT run_attempts_run_attempt_key UNIQUE (run_id, attempt_number),
    CONSTRAINT run_attempts_outcome_check CHECK ((outcome = ANY (ARRAY['succeeded'::text, 'failed'::text, 'timed_out'::text, 'canceled'::text])))
)
WITH (fillfactor=45, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

-- The open attempts, which are as many as the runs being executed. Ending an attempt changes
-- outcome, so that update writes the indexes. The index stays for the lost-worker reaper, which
-- would otherwise reach each running run's attempt one lookup at a time.
-- tenant-index: queue-scan
CREATE INDEX idx_run_attempts_open ON run_attempts (run_id) WHERE outcome IS NULL;

-- One row per running run. Concurrency limits count these rows, so a count cannot drift from
-- the runs that hold a slot.
CREATE TABLE run_slots (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    definition_id uuid NOT NULL,
    concurrency_key text,
    queue_name text NOT NULL,
    taken_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT run_slots_pkey PRIMARY KEY (run_id)
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

-- tenant-index: definition-lookup
CREATE INDEX idx_run_slots_definition ON run_slots (definition_id, concurrency_key);

-- The timeline of a run: state moves, logs and progress, at most 10,000 rows per run.
CREATE TABLE run_events (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    type text NOT NULL,
    level text,
    message text,
    data jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT run_events_pkey PRIMARY KEY (id)
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02, autovacuum_vacuum_cost_delay='10');

-- tenant-index: parent-lookup
CREATE INDEX idx_events_run_id ON run_events USING btree (run_id, created_at);

CREATE FUNCTION touch_run_updated_at() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_runs_touch BEFORE UPDATE ON runs
    FOR EACH ROW
    EXECUTE FUNCTION touch_run_updated_at();

-- Tells the writing session that its transaction owes idle executors a wake. The transaction
-- sends no NOTIFY itself, which would make every such commit queue on one database-wide lock:
-- the server sends one after the commit (internal/wake). The notice has SQLSTATE SW001 and
-- names the channel. It is a hint; executors poll too.
CREATE FUNCTION notify_queue_wake_insert_stmt() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
DECLARE
  queued_count bigint;
BEGIN
  SELECT COUNT(*) INTO queued_count
  FROM new_rows
  WHERE state = 'queued';

  IF queued_count > 0 THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_queue_wake';
  END IF;

  RETURN NULL;
END;
$$;

CREATE FUNCTION notify_queue_wake_update_stmt() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
DECLARE
  queued_count bigint;
BEGIN
  -- A run becomes claimable when it is queued, or when the retry time of a queued run is
  -- cleared, which changes no state.
  SELECT COUNT(*) INTO queued_count
  FROM new_rows n
  JOIN old_rows o ON o.id = n.id
  WHERE n.state = 'queued'
    AND (o.state IS DISTINCT FROM n.state
         OR (o.next_retry_at IS NOT NULL AND n.next_retry_at IS NULL));

  IF queued_count > 0 THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_queue_wake';
  END IF;

  RETURN NULL;
END;
$$;

CREATE TRIGGER trg_runs_queue_wake_insert_notify AFTER INSERT ON runs
    REFERENCING NEW TABLE AS new_rows
    FOR EACH STATEMENT EXECUTE FUNCTION notify_queue_wake_insert_stmt();

CREATE TRIGGER trg_runs_queue_wake_update_notify AFTER UPDATE ON runs
    REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows
    FOR EACH STATEMENT EXECUTE FUNCTION notify_queue_wake_update_stmt();
