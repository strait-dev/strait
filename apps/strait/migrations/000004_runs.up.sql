-- Runs, their side tables, the queue read models, the enqueue outbox, and workers.

CREATE SEQUENCE job_retries_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE job_run_cache_version_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE job_run_cache_versions_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE UNLOGGED SEQUENCE job_run_heartbeats_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE job_run_lifecycle_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE job_run_priority_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE job_run_ready_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE job_run_visibility_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE outbox_batches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE queue_batch_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE queue_batch_ticks_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE SEQUENCE queue_batches_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE FUNCTION cleanup_terminal_run_ephemeral_queue() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    DELETE FROM job_run_active_claims WHERE run_id = NEW.run_id;
    DELETE FROM job_run_queue WHERE run_id = NEW.run_id;
    RETURN NEW;
END;
$$;

CREATE FUNCTION dlq_counts_apply() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    old_dlq BOOLEAN := FALSE;
    new_dlq BOOLEAN := FALSE;
BEGIN
    IF TG_OP = 'INSERT' THEN
        new_dlq := NEW.status = 'dead_letter';
    ELSIF TG_OP = 'UPDATE' THEN
        old_dlq := OLD.status = 'dead_letter' AND (OLD.visible_until IS NULL OR OLD.visible_until > NOW());
        new_dlq := NEW.status = 'dead_letter' AND (NEW.visible_until IS NULL OR NEW.visible_until > NOW());
        -- Also drop the count when a row is soft-deleted (visible_until set).
        IF OLD.status = 'dead_letter' AND NEW.status = 'dead_letter'
           AND OLD.visible_until IS NULL AND NEW.visible_until IS NOT NULL THEN
            old_dlq := TRUE;
            new_dlq := FALSE;
        END IF;
    ELSIF TG_OP = 'DELETE' THEN
        old_dlq := OLD.status = 'dead_letter' AND (OLD.visible_until IS NULL OR OLD.visible_until > NOW());
    END IF;

    IF TG_OP IN ('UPDATE', 'DELETE') AND old_dlq THEN
        UPDATE dlq_counts
        SET count = GREATEST(count - 1, 0), updated_at = NOW()
        WHERE project_id = OLD.project_id AND job_id = OLD.job_id;
    END IF;
    IF TG_OP IN ('INSERT', 'UPDATE') AND new_dlq THEN
        INSERT INTO dlq_counts (project_id, job_id, count)
        VALUES (NEW.project_id, NEW.job_id, 1)
        ON CONFLICT (project_id, job_id)
        DO UPDATE SET count = dlq_counts.count + 1, updated_at = NOW();
    END IF;

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION job_active_counts_apply() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    old_active BOOLEAN := FALSE;
    new_active BOOLEAN := FALSE;
    old_key TEXT := '';
    new_key TEXT := '';
BEGIN
    IF TG_OP = 'INSERT' THEN
        new_active := NEW.status = 'running'
            AND (NEW.job_max_concurrency IS NOT NULL OR NEW.job_max_concurrency_per_key IS NOT NULL);
        new_key := COALESCE(NEW.concurrency_key, '');
    ELSIF TG_OP = 'UPDATE' THEN
        old_active := OLD.status = 'running'
            AND (OLD.job_max_concurrency IS NOT NULL OR OLD.job_max_concurrency_per_key IS NOT NULL);
        new_active := NEW.status = 'running'
            AND (NEW.job_max_concurrency IS NOT NULL OR NEW.job_max_concurrency_per_key IS NOT NULL);
        old_key := COALESCE(OLD.concurrency_key, '');
        new_key := COALESCE(NEW.concurrency_key, '');

        IF old_active
           AND new_active
           AND OLD.job_id = NEW.job_id
           AND old_key = new_key
        THEN
            RETURN NEW;
        END IF;
    ELSIF TG_OP = 'DELETE' THEN
        old_active := OLD.status = 'running'
            AND (OLD.job_max_concurrency IS NOT NULL OR OLD.job_max_concurrency_per_key IS NOT NULL);
        old_key := COALESCE(OLD.concurrency_key, '');
    END IF;

    IF TG_OP IN ('UPDATE', 'DELETE') AND old_active THEN
        UPDATE job_active_counts
        SET count = GREATEST(count - 1, 0), updated_at = NOW()
        WHERE job_id = OLD.job_id AND concurrency_key = old_key;
    END IF;

    IF TG_OP IN ('INSERT', 'UPDATE') AND new_active THEN
        INSERT INTO job_active_counts (job_id, concurrency_key, count)
        VALUES (NEW.job_id, new_key, 1)
        ON CONFLICT (job_id, concurrency_key)
        DO UPDATE SET count = job_active_counts.count + 1, updated_at = NOW();
    END IF;

    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION notify_queue_entries_claimable_insert_stmt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  claimable_count bigint;
BEGIN
  SELECT COUNT(*) INTO claimable_count
  FROM new_rows
  WHERE status = 'ready'
    AND batch_id IS NOT NULL;

  IF claimable_count > 0 THEN
    PERFORM pg_notify(
      'strait_queue_wake',
      format('queue_entries_insert:%s:%s:%s', txid_current(), clock_timestamp(), claimable_count)
    );
  END IF;

  RETURN NULL;
END;
$$;

CREATE FUNCTION notify_queue_entries_claimable_update_stmt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  claimable_count bigint;
BEGIN
  SELECT COUNT(*) INTO claimable_count
  FROM new_rows n
  JOIN old_rows o ON o.run_id = n.run_id
  WHERE n.status = 'ready'
    AND n.batch_id IS NOT NULL
    AND (o.status IS DISTINCT FROM n.status OR o.batch_id IS DISTINCT FROM n.batch_id);

  IF claimable_count > 0 THEN
    PERFORM pg_notify(
      'strait_queue_wake',
      format('queue_entries_update:%s:%s:%s', txid_current(), clock_timestamp(), claimable_count)
    );
  END IF;

  RETURN NULL;
END;
$$;

CREATE FUNCTION notify_queue_wake_insert_stmt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  queued_count bigint;
BEGIN
  SELECT COUNT(*) INTO queued_count
  FROM new_rows
  WHERE status = 'queued';

  IF queued_count > 0 THEN
    PERFORM pg_notify(
      'strait_queue_wake',
      format('insert:%s:%s:%s', txid_current(), clock_timestamp(), queued_count)
    );
  END IF;

  RETURN NULL;
END;
$$;

CREATE FUNCTION notify_queue_wake_update_stmt() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  queued_count bigint;
BEGIN
  SELECT COUNT(*) INTO queued_count
  FROM new_rows n
  JOIN old_rows o ON o.id = n.id AND o.created_at = n.created_at
  WHERE n.status = 'queued'
    AND o.status IS DISTINCT FROM n.status;

  IF queued_count > 0 THEN
    PERFORM pg_notify(
      'strait_queue_wake',
      format('update:%s:%s:%s', txid_current(), clock_timestamp(), queued_count)
    );
  END IF;

  RETURN NULL;
END;
$$;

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

CREATE FUNCTION queue_entry_ack_on_run_status() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
  IF NEW.status IN ('running', 'completed', 'failed', 'timed_out', 'canceled', 'expired', 'dead_letter') THEN
    UPDATE queue_entries
    SET status = 'acked',
        acked_at = COALESCE(acked_at, NOW()),
        lease_owner = NULL,
        lease_expires_at = NULL,
        updated_at = NOW()
    WHERE run_id = NEW.id
      AND status IN ('ready', 'leased');
  END IF;

  RETURN NEW;
END;
$$;

CREATE FUNCTION queue_entry_sync_on_queued_status() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
  claim_reset BOOLEAN;
  job_environment_id UUID;
BEGIN
  IF current_setting('strait.queue_backend', true) = 'pgque' THEN
    RETURN NEW;
  END IF;

  SELECT j.environment_id
  INTO job_environment_id
  FROM jobs j
  WHERE j.id = NEW.job_id;

  IF NEW.status <> 'queued' THEN
    UPDATE queue_entries
    SET run_status = NEW.status,
        job_id = NEW.job_id,
        project_id = NEW.project_id,
        priority = NEW.priority,
        run_created_at = COALESCE(NEW.created_at, NOW()),
        available_at = GREATEST(
            COALESCE(NEW.scheduled_at, '-infinity'::timestamptz),
            COALESCE(NEW.next_retry_at, '-infinity'::timestamptz),
            COALESCE(NEW.created_at, NOW())
        ),
        concurrency_key = COALESCE(NEW.concurrency_key, ''),
        job_enabled = NEW.job_enabled,
        job_paused = NEW.job_paused,
        job_max_concurrency = NEW.job_max_concurrency,
        job_max_concurrency_per_key = NEW.job_max_concurrency_per_key,
        scheduled_at = NEW.scheduled_at,
        next_retry_at = NEW.next_retry_at,
        execution_mode = COALESCE(NULLIF(NEW.execution_mode, ''), 'http'),
        queue_name = COALESCE(NULLIF(NEW.queue_name, ''), 'default'),
        environment_id = job_environment_id,
        updated_at = NOW()
    WHERE run_id = NEW.id;

    RETURN NEW;
  END IF;

  IF TG_OP = 'INSERT' THEN
    claim_reset := TRUE;
  ELSE
    claim_reset := OLD.status IS DISTINCT FROM NEW.status;
  END IF;

  INSERT INTO queue_entries (
      run_id,
      job_id,
      project_id,
      priority,
      run_created_at,
      available_at,
      status,
      concurrency_key,
      run_status,
      job_enabled,
      job_paused,
      job_max_concurrency,
      job_max_concurrency_per_key,
      scheduled_at,
      next_retry_at,
      execution_mode,
      queue_name,
      environment_id
  )
  VALUES (
      NEW.id,
      NEW.job_id,
      NEW.project_id,
      NEW.priority,
      COALESCE(NEW.created_at, NOW()),
      GREATEST(
          COALESCE(NEW.scheduled_at, '-infinity'::timestamptz),
          COALESCE(NEW.next_retry_at, '-infinity'::timestamptz),
          COALESCE(NEW.created_at, NOW())
      ),
      'ready',
      COALESCE(NEW.concurrency_key, ''),
      NEW.status,
      NEW.job_enabled,
      NEW.job_paused,
      NEW.job_max_concurrency,
      NEW.job_max_concurrency_per_key,
      NEW.scheduled_at,
      NEW.next_retry_at,
      COALESCE(NULLIF(NEW.execution_mode, ''), 'http'),
      COALESCE(NULLIF(NEW.queue_name, ''), 'default'),
      job_environment_id
  )
  ON CONFLICT (run_id) DO UPDATE
  SET job_id = EXCLUDED.job_id,
      project_id = EXCLUDED.project_id,
      priority = EXCLUDED.priority,
      run_created_at = EXCLUDED.run_created_at,
      available_at = EXCLUDED.available_at,
      concurrency_key = EXCLUDED.concurrency_key,
      run_status = EXCLUDED.run_status,
      job_enabled = EXCLUDED.job_enabled,
      job_paused = EXCLUDED.job_paused,
      job_max_concurrency = EXCLUDED.job_max_concurrency,
      job_max_concurrency_per_key = EXCLUDED.job_max_concurrency_per_key,
      scheduled_at = EXCLUDED.scheduled_at,
      next_retry_at = EXCLUDED.next_retry_at,
      execution_mode = EXCLUDED.execution_mode,
      queue_name = EXCLUDED.queue_name,
      environment_id = EXCLUDED.environment_id,
      status = CASE
          WHEN NOT claim_reset
           AND queue_entries.status = 'leased'
           AND queue_entries.lease_expires_at > NOW()
          THEN queue_entries.status
          ELSE 'ready'
      END,
      batch_id = CASE
          WHEN NOT claim_reset
           AND queue_entries.status = 'leased'
           AND queue_entries.lease_expires_at > NOW()
          THEN queue_entries.batch_id
          ELSE NULL
      END,
      lease_owner = CASE
          WHEN NOT claim_reset
           AND queue_entries.status = 'leased'
           AND queue_entries.lease_expires_at > NOW()
          THEN queue_entries.lease_owner
          ELSE NULL
      END,
      lease_expires_at = CASE
          WHEN NOT claim_reset
           AND queue_entries.status = 'leased'
           AND queue_entries.lease_expires_at > NOW()
          THEN queue_entries.lease_expires_at
          ELSE NULL
      END,
      acked_at = NULL,
      updated_at = NOW();

  RETURN NEW;
END;
$$;

CREATE FUNCTION seed_job_config_on_insert() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NEW.job_enabled IS NULL
       OR NEW.job_paused IS NULL
       OR NEW.job_max_concurrency IS NULL
       OR NEW.job_max_concurrency_per_key IS NULL THEN
        SELECT j.enabled, j.paused, j.max_concurrency, j.max_concurrency_per_key
        INTO NEW.job_enabled, NEW.job_paused, NEW.job_max_concurrency, NEW.job_max_concurrency_per_key
        FROM jobs j
        WHERE j.id = NEW.job_id;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION strait_next_run_cache_version(p_run_id uuid) RETURNS bigint
    LANGUAGE plpgsql
    AS $$
BEGIN
    RETURN nextval('job_run_cache_version_seq'::regclass);
END;
$$;

CREATE FUNCTION sync_job_run_state_from_job_runs() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    job_environment_id UUID;
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM job_run_state WHERE run_id = OLD.id;
        RETURN OLD;
    END IF;

    SELECT j.environment_id
    INTO job_environment_id
    FROM jobs j
    WHERE j.id = NEW.job_id;

    INSERT INTO job_run_state (
        run_id,
        project_id,
        job_id,
        status,
        failure_reason,
        attempt,
        priority,
        scheduled_at,
        started_at,
        finished_at,
        heartbeat_at,
        next_retry_at,
        expires_at,
        concurrency_key,
        execution_mode,
        queue_name,
        environment_id,
        job_enabled,
        job_paused,
        job_max_concurrency,
        job_max_concurrency_per_key,
        updated_at
    )
    VALUES (
        NEW.id,
        NEW.project_id,
        NEW.job_id,
        NEW.status,
        NEW.failure_reason,
        NEW.attempt,
        NEW.priority,
        NEW.scheduled_at,
        NEW.started_at,
        NEW.finished_at,
        NEW.heartbeat_at,
        NEW.next_retry_at,
        NEW.expires_at,
        COALESCE(NEW.concurrency_key, ''),
        COALESCE(NULLIF(NEW.execution_mode, ''), 'http'),
        COALESCE(NULLIF(NEW.queue_name, ''), 'default'),
        job_environment_id,
        COALESCE(NEW.job_enabled, TRUE),
        COALESCE(NEW.job_paused, FALSE),
        NEW.job_max_concurrency,
        NEW.job_max_concurrency_per_key,
        NOW()
    )
    ON CONFLICT (run_id) DO UPDATE
    SET project_id = EXCLUDED.project_id,
        job_id = EXCLUDED.job_id,
        status = EXCLUDED.status,
        failure_reason = EXCLUDED.failure_reason,
        attempt = EXCLUDED.attempt,
        priority = EXCLUDED.priority,
        scheduled_at = EXCLUDED.scheduled_at,
        started_at = EXCLUDED.started_at,
        finished_at = EXCLUDED.finished_at,
        heartbeat_at = EXCLUDED.heartbeat_at,
        next_retry_at = EXCLUDED.next_retry_at,
        expires_at = EXCLUDED.expires_at,
        concurrency_key = EXCLUDED.concurrency_key,
        execution_mode = EXCLUDED.execution_mode,
        queue_name = EXCLUDED.queue_name,
        environment_id = EXCLUDED.environment_id,
        job_enabled = EXCLUDED.job_enabled,
        job_paused = EXCLUDED.job_paused,
        job_max_concurrency = EXCLUDED.job_max_concurrency,
        job_max_concurrency_per_key = EXCLUDED.job_max_concurrency_per_key,
        updated_at = NOW();

    RETURN NEW;
END;
$$;

CREATE FUNCTION trg_job_runs_sync_claim_queue() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'public', 'pg_catalog'
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        DELETE FROM job_run_queue WHERE run_id = OLD.id;
        RETURN OLD;
    END IF;

    IF TG_OP = 'INSERT' THEN
        IF NEW.status IN ('queued', 'scheduled') THEN
            INSERT INTO job_run_queue (
                run_id, job_id, project_id, priority, created_at,
                scheduled_at, next_retry_at, concurrency_key,
                job_max_concurrency, job_max_concurrency_per_key,
                job_enabled, job_paused, execution_mode, queue_name
            )
            SELECT
                NEW.id, NEW.job_id, NEW.project_id, NEW.priority, NEW.created_at,
                NEW.scheduled_at, NEW.next_retry_at, NEW.concurrency_key,
                j.max_concurrency, j.max_concurrency_per_key,
                j.enabled, j.paused, NEW.execution_mode, NEW.queue_name
            FROM jobs j
            WHERE j.id = NEW.job_id
            ON CONFLICT (run_id) DO NOTHING;
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.status IN ('queued', 'scheduled') THEN
        INSERT INTO job_run_queue (
            run_id, job_id, project_id, priority, created_at,
            scheduled_at, next_retry_at, concurrency_key,
            job_max_concurrency, job_max_concurrency_per_key,
            job_enabled, job_paused, execution_mode, queue_name
        )
        SELECT
            NEW.id, NEW.job_id, NEW.project_id, NEW.priority, NEW.created_at,
            NEW.scheduled_at, NEW.next_retry_at, NEW.concurrency_key,
            j.max_concurrency, j.max_concurrency_per_key,
            j.enabled, j.paused, NEW.execution_mode, NEW.queue_name
        FROM jobs j
        WHERE j.id = NEW.job_id
        ON CONFLICT (run_id) DO UPDATE SET
            priority = EXCLUDED.priority,
            scheduled_at = EXCLUDED.scheduled_at,
            next_retry_at = EXCLUDED.next_retry_at,
            concurrency_key = EXCLUDED.concurrency_key,
            job_max_concurrency = EXCLUDED.job_max_concurrency,
            job_max_concurrency_per_key = EXCLUDED.job_max_concurrency_per_key,
            job_enabled = EXCLUDED.job_enabled,
            job_paused = EXCLUDED.job_paused,
            execution_mode = EXCLUDED.execution_mode,
            queue_name = EXCLUDED.queue_name;
    ELSE
        DELETE FROM job_run_queue WHERE run_id = NEW.id;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TABLE batch_buffer (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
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

CREATE TABLE dlq_counts (
    project_id uuid NOT NULL,
    job_id uuid NOT NULL,
    count integer DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE enqueue_outbox (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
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
    response_headers jsonb
);

CREATE TABLE job_active_counts (
    job_id uuid NOT NULL,
    concurrency_key text DEFAULT ''::text NOT NULL,
    count integer DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (fillfactor='70', autovacuum_vacuum_scale_factor='0.01', autovacuum_vacuum_cost_limit='1000', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE job_retries (
    run_id uuid NOT NULL,
    next_retry_at timestamp with time zone,
    attempt integer DEFAULT 1 NOT NULL,
    scheduled_at timestamp with time zone DEFAULT now() NOT NULL,
    id bigint NOT NULL,
    cleared boolean DEFAULT false NOT NULL
);

CREATE TABLE job_run_active_claims (
    run_id uuid NOT NULL,
    ready_generation bigint NOT NULL,
    attempt integer NOT NULL,
    started_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (fillfactor='100', autovacuum_vacuum_threshold='1000', autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_threshold='1000', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE job_run_cache_versions (
    run_id uuid NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    id bigint NOT NULL
);

CREATE UNLOGGED TABLE job_run_heartbeats (
    run_id uuid NOT NULL,
    heartbeat_at timestamp with time zone DEFAULT now() NOT NULL,
    id bigint NOT NULL,
    cleared boolean DEFAULT false NOT NULL
);

CREATE TABLE job_run_idempotency (
    job_id uuid NOT NULL,
    idempotency_key text NOT NULL,
    run_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone
);

CREATE TABLE job_run_lifecycle_events (
    id bigint NOT NULL,
    run_id uuid NOT NULL,
    from_status text,
    to_status text NOT NULL,
    attempt integer NOT NULL,
    fields jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT job_run_lifecycle_events_from_status_check CHECK ((from_status = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text]))),
    CONSTRAINT job_run_lifecycle_events_to_status_check CHECK ((to_status = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text])))
);

CREATE TABLE job_run_priority_events (
    id bigint NOT NULL,
    run_id uuid NOT NULL,
    priority integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE job_run_queue (
    run_id uuid NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    priority integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    scheduled_at timestamp with time zone,
    next_retry_at timestamp with time zone,
    concurrency_key text,
    job_max_concurrency integer,
    job_max_concurrency_per_key integer,
    job_enabled boolean DEFAULT true NOT NULL,
    job_paused boolean DEFAULT false NOT NULL,
    queue_name text DEFAULT 'default'::text NOT NULL,
    execution_mode text DEFAULT 'http'::text
)
WITH (autovacuum_vacuum_threshold='50', autovacuum_vacuum_scale_factor='0.005', autovacuum_vacuum_cost_delay='0', autovacuum_vacuum_cost_limit='2000', autovacuum_analyze_threshold='50', autovacuum_analyze_scale_factor='0.005', fillfactor='90');

CREATE TABLE job_run_ready_events (
    id bigint NOT NULL,
    run_id uuid NOT NULL,
    ready_generation bigint NOT NULL,
    attempt integer,
    reason text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE job_run_state (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    job_id uuid NOT NULL,
    status text NOT NULL,
    failure_reason text,
    attempt integer DEFAULT 1 NOT NULL,
    priority integer DEFAULT 0 NOT NULL,
    scheduled_at timestamp with time zone,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    heartbeat_at timestamp with time zone,
    next_retry_at timestamp with time zone,
    expires_at timestamp with time zone,
    concurrency_key text DEFAULT ''::text NOT NULL,
    execution_mode text DEFAULT 'http'::text NOT NULL,
    queue_name text DEFAULT 'default'::text NOT NULL,
    job_enabled boolean DEFAULT true NOT NULL,
    job_paused boolean DEFAULT false NOT NULL,
    job_max_concurrency integer,
    job_max_concurrency_per_key integer,
    lease_owner text,
    lease_expires_at timestamp with time zone,
    ready_generation bigint DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    environment_id uuid,
    CONSTRAINT job_run_state_status_check CHECK ((status = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text]))),
    CONSTRAINT job_run_state_failure_reason_check CHECK ((failure_reason = ANY (ARRAY['job_error'::text, 'system_error'::text, 'crash'::text, 'non_retryable'::text, 'unreachable'::text, 'code_changed'::text]))),
    CONSTRAINT job_run_state_failure_reason_state_check CHECK (((status = ANY (ARRAY['failed'::text, 'dead_letter'::text])) = (failure_reason IS NOT NULL))),
    CONSTRAINT job_run_state_code_changed_check CHECK (((failure_reason <> 'code_changed'::text) OR (status = 'dead_letter'::text)))
)
WITH (fillfactor='70', autovacuum_vacuum_threshold='50', autovacuum_vacuum_scale_factor='0.005', autovacuum_vacuum_cost_delay='0', autovacuum_vacuum_cost_limit='2000', autovacuum_analyze_threshold='50', autovacuum_analyze_scale_factor='0.005');

CREATE TABLE job_run_terminal_state (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    job_id uuid NOT NULL,
    status text NOT NULL,
    failure_reason text,
    attempt integer DEFAULT 1 NOT NULL,
    priority integer DEFAULT 0 NOT NULL,
    scheduled_at timestamp with time zone,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    heartbeat_at timestamp with time zone,
    next_retry_at timestamp with time zone,
    expires_at timestamp with time zone,
    concurrency_key text DEFAULT ''::text NOT NULL,
    execution_mode text DEFAULT 'http'::text NOT NULL,
    queue_name text DEFAULT 'default'::text NOT NULL,
    environment_id uuid,
    job_enabled boolean DEFAULT true NOT NULL,
    job_paused boolean DEFAULT false NOT NULL,
    job_max_concurrency integer,
    job_max_concurrency_per_key integer,
    ready_generation bigint DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT job_run_terminal_state_status_check CHECK ((status = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text]))),
    CONSTRAINT job_run_terminal_state_failure_reason_check CHECK ((failure_reason = ANY (ARRAY['job_error'::text, 'system_error'::text, 'crash'::text, 'non_retryable'::text, 'unreachable'::text, 'code_changed'::text]))),
    CONSTRAINT job_run_terminal_state_failure_reason_state_check CHECK (((status = ANY (ARRAY['failed'::text, 'dead_letter'::text])) = (failure_reason IS NOT NULL))),
    CONSTRAINT job_run_terminal_state_code_changed_check CHECK (((failure_reason <> 'code_changed'::text) OR (status = 'dead_letter'::text)))
)
WITH (fillfactor='100', autovacuum_vacuum_threshold='1000', autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_threshold='1000', autovacuum_analyze_scale_factor='0.02');

CREATE TABLE job_run_visibility_events (
    id bigint NOT NULL,
    run_id uuid NOT NULL,
    visible_until timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE job_runs (
    id uuid DEFAULT uuidv7() CONSTRAINT job_runs_id_not_null1 NOT NULL,
    job_id uuid CONSTRAINT job_runs_job_id_not_null1 NOT NULL,
    project_id uuid CONSTRAINT job_runs_project_id_not_null1 NOT NULL,
    status text DEFAULT 'queued'::text CONSTRAINT job_runs_status_not_null1 NOT NULL,
    attempt integer DEFAULT 1 CONSTRAINT job_runs_attempt_not_null1 NOT NULL,
    payload jsonb,
    result jsonb,
    error text,
    triggered_by text DEFAULT 'manual'::text CONSTRAINT job_runs_triggered_by_not_null1 NOT NULL,
    scheduled_at timestamp with time zone,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    heartbeat_at timestamp with time zone,
    next_retry_at timestamp with time zone,
    expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() CONSTRAINT job_runs_created_at_not_null1 NOT NULL,
    parent_run_id uuid,
    priority integer DEFAULT 0 CONSTRAINT job_runs_priority_not_null1 NOT NULL,
    idempotency_key text,
    job_version integer DEFAULT 1 CONSTRAINT job_runs_job_version_not_null1 NOT NULL,
    workflow_step_run_id uuid,
    failure_reason text,
    metadata jsonb DEFAULT '{}'::jsonb CONSTRAINT job_runs_metadata_not_null1 NOT NULL,
    execution_trace jsonb,
    debug_mode boolean DEFAULT false CONSTRAINT job_runs_debug_mode_not_null1 NOT NULL,
    continuation_of uuid,
    lineage_depth integer DEFAULT 0 CONSTRAINT job_runs_lineage_depth_not_null1 NOT NULL,
    max_attempts_override integer,
    timeout_secs_override integer,
    retry_backoff text,
    retry_initial_delay_secs integer,
    retry_max_delay_secs integer,
    created_by text,
    job_version_id text,
    tags jsonb DEFAULT '{}'::jsonb CONSTRAINT job_runs_tags_not_null1 NOT NULL,
    batch_id uuid,
    concurrency_key text,
    execution_mode text DEFAULT 'http'::text NOT NULL,
    is_rollback boolean DEFAULT false NOT NULL,
    visible_until timestamp with time zone,
    job_enabled boolean,
    job_paused boolean,
    job_max_concurrency integer,
    job_max_concurrency_per_key integer,
    replayed_run_id uuid,
    queue_name text DEFAULT 'default'::text NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT job_runs_cache_version_nn CHECK ((cache_version IS NOT NULL)),
    CONSTRAINT job_runs_execution_mode_check CHECK ((execution_mode = ANY (ARRAY['http'::text, 'worker'::text]))),
    CONSTRAINT job_runs_status_check CHECK ((status = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text]))),
    CONSTRAINT job_runs_failure_reason_check CHECK ((failure_reason = ANY (ARRAY['job_error'::text, 'system_error'::text, 'crash'::text, 'non_retryable'::text, 'unreachable'::text, 'code_changed'::text]))),
    CONSTRAINT job_runs_failure_reason_state_check CHECK (((status = ANY (ARRAY['failed'::text, 'dead_letter'::text])) = (failure_reason IS NOT NULL))),
    CONSTRAINT job_runs_code_changed_check CHECK (((failure_reason <> 'code_changed'::text) OR (status = 'dead_letter'::text)))
)
PARTITION BY RANGE (created_at);

CREATE TABLE job_runs_default PARTITION OF job_runs DEFAULT
WITH (fillfactor=85, autovacuum_vacuum_cost_limit=1000);

CREATE TABLE job_runs_history (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    status text NOT NULL,
    attempt integer DEFAULT 1 NOT NULL,
    payload jsonb,
    result jsonb,
    metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    error text,
    failure_reason text,
    triggered_by text DEFAULT 'manual'::text NOT NULL,
    scheduled_at timestamp with time zone,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    heartbeat_at timestamp with time zone,
    next_retry_at timestamp with time zone,
    expires_at timestamp with time zone,
    parent_run_id uuid,
    priority integer DEFAULT 0 NOT NULL,
    idempotency_key text,
    job_version integer DEFAULT 1 NOT NULL,
    workflow_step_run_id uuid,
    execution_trace jsonb,
    debug_mode boolean DEFAULT false NOT NULL,
    continuation_of uuid,
    lineage_depth integer DEFAULT 0 NOT NULL,
    tags jsonb DEFAULT '{}'::jsonb NOT NULL,
    job_version_id text,
    created_by text,
    concurrency_key text,
    batch_id uuid,
    execution_mode text,
    is_rollback boolean DEFAULT false NOT NULL,
    replayed_run_id uuid,
    max_attempts_override integer,
    timeout_secs_override integer,
    retry_backoff text,
    retry_initial_delay_secs integer,
    retry_max_delay_secs integer,
    visible_until timestamp with time zone,
    job_enabled boolean,
    job_paused boolean,
    job_max_concurrency integer,
    job_max_concurrency_per_key integer,
    created_at timestamp with time zone NOT NULL,
    archived_at timestamp with time zone DEFAULT now() NOT NULL,
    queue_name text DEFAULT 'default'::text NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT job_runs_history_cache_version_nn CHECK ((cache_version IS NOT NULL)),
    CONSTRAINT job_runs_history_status_check CHECK ((status = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text]))),
    CONSTRAINT job_runs_history_failure_reason_check CHECK ((failure_reason = ANY (ARRAY['job_error'::text, 'system_error'::text, 'crash'::text, 'non_retryable'::text, 'unreachable'::text, 'code_changed'::text]))),
    CONSTRAINT job_runs_history_failure_reason_state_check CHECK (((status = ANY (ARRAY['failed'::text, 'dead_letter'::text])) = (failure_reason IS NOT NULL))),
    CONSTRAINT job_runs_history_code_changed_check CHECK (((failure_reason <> 'code_changed'::text) OR (status = 'dead_letter'::text)))
)
WITH (fillfactor='100', autovacuum_vacuum_scale_factor='0.1');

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

CREATE TABLE queue_batch_seal_state (
    id boolean DEFAULT true NOT NULL,
    last_sealed_until timestamp with time zone DEFAULT '-infinity'::timestamp with time zone NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT queue_batch_seal_state_id_check CHECK (id)
);

CREATE TABLE queue_batch_ticks (
    id bigint NOT NULL,
    tick_at timestamp with time zone DEFAULT now() NOT NULL,
    sealed_until timestamp with time zone NOT NULL,
    batch_id bigint
);

CREATE TABLE queue_batches (
    id bigint NOT NULL,
    sealed_at timestamp with time zone DEFAULT now() NOT NULL,
    sealed_until timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE queue_entries (
    run_id uuid NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    priority integer DEFAULT 0 NOT NULL,
    run_created_at timestamp with time zone DEFAULT now() NOT NULL,
    available_at timestamp with time zone DEFAULT now() NOT NULL,
    batch_id bigint,
    status text DEFAULT 'ready'::text NOT NULL,
    lease_owner text,
    lease_expires_at timestamp with time zone,
    claimed_at timestamp with time zone,
    acked_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    concurrency_key text DEFAULT ''::text,
    run_status text DEFAULT 'queued'::text,
    job_enabled boolean,
    job_paused boolean,
    job_max_concurrency integer,
    job_max_concurrency_per_key integer,
    scheduled_at timestamp with time zone,
    next_retry_at timestamp with time zone,
    execution_mode text DEFAULT 'http'::text,
    queue_name text DEFAULT 'default'::text,
    environment_id uuid,
    CONSTRAINT queue_entries_status_check CHECK ((status = ANY (ARRAY['ready'::text, 'leased'::text, 'acked'::text]))),
    CONSTRAINT queue_entries_run_status_check CHECK ((run_status = ANY (ARRAY['scheduled'::text, 'queued'::text, 'running'::text, 'waiting'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'expired'::text, 'canceled'::text, 'dead_letter'::text])))
);

CREATE TABLE run_checkpoints (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    sequence integer NOT NULL,
    source text DEFAULT 'auto'::text NOT NULL,
    state jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE run_events (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    type text NOT NULL,
    level text,
    message text,
    data jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
)
WITH (autovacuum_vacuum_scale_factor='0.05', autovacuum_analyze_scale_factor='0.02', autovacuum_vacuum_cost_delay='10');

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
        partition_name := 'job_runs_p' || TO_CHAR(start_date, 'YYYY_MM');
        EXECUTE format(
            'CREATE TABLE %I PARTITION OF job_runs FOR VALUES FROM (%L) TO (%L) WITH (fillfactor=85, autovacuum_vacuum_cost_limit=1000)',
            partition_name, start_date, end_date
        );
    END LOOP;
END $$;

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

ALTER SEQUENCE job_retries_id_seq OWNED BY job_retries.id;

ALTER SEQUENCE job_run_cache_versions_id_seq OWNED BY job_run_cache_versions.id;

ALTER SEQUENCE job_run_heartbeats_id_seq OWNED BY job_run_heartbeats.id;

ALTER SEQUENCE job_run_lifecycle_events_id_seq OWNED BY job_run_lifecycle_events.id;

ALTER SEQUENCE job_run_priority_events_id_seq OWNED BY job_run_priority_events.id;

ALTER SEQUENCE job_run_ready_events_id_seq OWNED BY job_run_ready_events.id;

ALTER SEQUENCE job_run_visibility_events_id_seq OWNED BY job_run_visibility_events.id;

ALTER SEQUENCE outbox_batches_id_seq OWNED BY outbox_batches.id;

ALTER SEQUENCE queue_batch_ticks_id_seq OWNED BY queue_batch_ticks.id;

ALTER SEQUENCE queue_batches_id_seq OWNED BY queue_batches.id;

ALTER TABLE ONLY job_retries ALTER COLUMN id SET DEFAULT nextval('job_retries_id_seq'::regclass);

ALTER TABLE ONLY job_run_cache_versions ALTER COLUMN id SET DEFAULT nextval('job_run_cache_versions_id_seq'::regclass);

ALTER TABLE ONLY job_run_heartbeats ALTER COLUMN id SET DEFAULT nextval('job_run_heartbeats_id_seq'::regclass);

ALTER TABLE ONLY job_run_lifecycle_events ALTER COLUMN id SET DEFAULT nextval('job_run_lifecycle_events_id_seq'::regclass);

ALTER TABLE ONLY job_run_priority_events ALTER COLUMN id SET DEFAULT nextval('job_run_priority_events_id_seq'::regclass);

ALTER TABLE ONLY job_run_ready_events ALTER COLUMN id SET DEFAULT nextval('job_run_ready_events_id_seq'::regclass);

ALTER TABLE ONLY job_run_visibility_events ALTER COLUMN id SET DEFAULT nextval('job_run_visibility_events_id_seq'::regclass);

ALTER TABLE ONLY outbox_batches ALTER COLUMN id SET DEFAULT nextval('outbox_batches_id_seq'::regclass);

ALTER TABLE ONLY queue_batch_ticks ALTER COLUMN id SET DEFAULT nextval('queue_batch_ticks_id_seq'::regclass);

ALTER TABLE ONLY queue_batches ALTER COLUMN id SET DEFAULT nextval('queue_batches_id_seq'::regclass);

ALTER TABLE ONLY batch_buffer
    ADD CONSTRAINT batch_buffer_pkey PRIMARY KEY (id);

ALTER TABLE ONLY batch_operations
    ADD CONSTRAINT batch_operations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY debounce_pending
    ADD CONSTRAINT debounce_pending_job_id_debounce_key_key UNIQUE (job_id, debounce_key);

ALTER TABLE ONLY debounce_pending
    ADD CONSTRAINT debounce_pending_pkey PRIMARY KEY (id);

ALTER TABLE ONLY dlq_counts
    ADD CONSTRAINT dlq_counts_pkey PRIMARY KEY (project_id, job_id);

ALTER TABLE ONLY enqueue_outbox_history
    ADD CONSTRAINT enqueue_outbox_history_pkey PRIMARY KEY (id, consumed_at);

ALTER TABLE ONLY enqueue_outbox_history_default
    ADD CONSTRAINT enqueue_outbox_history_default_pkey PRIMARY KEY (id, consumed_at);

ALTER TABLE ONLY enqueue_outbox
    ADD CONSTRAINT enqueue_outbox_pkey PRIMARY KEY (id);

ALTER TABLE ONLY idempotency_keys
    ADD CONSTRAINT idempotency_keys_pkey PRIMARY KEY (project_id, key);

ALTER TABLE ONLY job_active_counts
    ADD CONSTRAINT job_active_counts_pkey PRIMARY KEY (job_id, concurrency_key);

ALTER TABLE ONLY job_retries
    ADD CONSTRAINT job_retries_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_run_active_claims
    ADD CONSTRAINT job_run_active_claims_pkey PRIMARY KEY (run_id, ready_generation);

ALTER TABLE ONLY job_run_cache_versions
    ADD CONSTRAINT job_run_cache_versions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_run_heartbeats
    ADD CONSTRAINT job_run_heartbeats_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_run_idempotency
    ADD CONSTRAINT job_run_idempotency_pkey PRIMARY KEY (job_id, idempotency_key);

ALTER TABLE ONLY job_run_lifecycle_events
    ADD CONSTRAINT job_run_lifecycle_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_run_priority_events
    ADD CONSTRAINT job_run_priority_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_run_queue
    ADD CONSTRAINT job_run_queue_pkey PRIMARY KEY (run_id);

ALTER TABLE ONLY job_run_ready_events
    ADD CONSTRAINT job_run_ready_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_run_ready_events
    ADD CONSTRAINT job_run_ready_events_run_id_ready_generation_reason_key UNIQUE (run_id, ready_generation, reason);

ALTER TABLE ONLY job_run_state
    ADD CONSTRAINT job_run_state_pkey PRIMARY KEY (run_id);

ALTER TABLE ONLY job_run_terminal_state
    ADD CONSTRAINT job_run_terminal_state_pkey PRIMARY KEY (run_id);

ALTER TABLE ONLY job_run_visibility_events
    ADD CONSTRAINT job_run_visibility_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_runs
    ADD CONSTRAINT job_runs_pkey1 PRIMARY KEY (id, created_at);

ALTER TABLE ONLY job_runs_default
    ADD CONSTRAINT job_runs_default_pkey PRIMARY KEY (id, created_at);

ALTER TABLE ONLY job_runs_history
    ADD CONSTRAINT job_runs_history_pkey PRIMARY KEY (id);

ALTER TABLE ONLY outbox_batches
    ADD CONSTRAINT outbox_batches_pkey PRIMARY KEY (id);

ALTER TABLE ONLY outbox_claims
    ADD CONSTRAINT outbox_claims_pkey PRIMARY KEY (outbox_id);

ALTER TABLE ONLY queue_batch_seal_state
    ADD CONSTRAINT queue_batch_seal_state_pkey PRIMARY KEY (id);

ALTER TABLE ONLY queue_batch_ticks
    ADD CONSTRAINT queue_batch_ticks_pkey PRIMARY KEY (id);

ALTER TABLE ONLY queue_batches
    ADD CONSTRAINT queue_batches_pkey PRIMARY KEY (id);

ALTER TABLE ONLY queue_entries
    ADD CONSTRAINT queue_entries_pkey PRIMARY KEY (run_id);

ALTER TABLE ONLY run_checkpoints
    ADD CONSTRAINT run_checkpoints_pkey PRIMARY KEY (id);

ALTER TABLE ONLY run_checkpoints
    ADD CONSTRAINT run_checkpoints_run_id_sequence_key UNIQUE (run_id, sequence);

ALTER TABLE ONLY run_events
    ADD CONSTRAINT run_events_pkey PRIMARY KEY (id);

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

CREATE INDEX idx_debounce_pending_fire ON debounce_pending USING btree (fire_at);

CREATE INDEX idx_enqueue_outbox_quarantined ON enqueue_outbox USING btree (project_id, consumed_at DESC, id DESC) WHERE ((consumed_at IS NOT NULL) AND (error IS NOT NULL) AND (error <> ''::text));

CREATE UNIQUE INDEX idx_enqueue_outbox_retry_of_active ON enqueue_outbox USING btree (retry_of_outbox_id) WHERE ((retry_of_outbox_id IS NOT NULL) AND (consumed_at IS NULL));

CREATE INDEX idx_enqueue_outbox_unconsumed ON enqueue_outbox USING btree (created_at) WHERE (consumed_at IS NULL);

CREATE INDEX idx_events_run_id ON run_events USING btree (run_id, created_at);

CREATE INDEX idx_idempotency_expires ON job_run_idempotency USING btree (expires_at) WHERE (expires_at IS NOT NULL);

CREATE INDEX idx_idempotency_keys_expires ON idempotency_keys USING btree (expires_at) WHERE (expires_at IS NOT NULL);

CREATE INDEX idx_job_retries_due ON job_retries USING btree (next_retry_at, id) WHERE ((cleared = false) AND (next_retry_at IS NOT NULL));

CREATE INDEX idx_job_retries_latest ON job_retries USING btree (run_id, id DESC);

CREATE INDEX idx_job_run_cache_versions_latest ON job_run_cache_versions USING btree (run_id, id DESC);

CREATE INDEX idx_job_run_heartbeats_latest ON job_run_heartbeats USING btree (run_id, id DESC);

CREATE INDEX idx_job_run_heartbeats_stale ON job_run_heartbeats USING btree (heartbeat_at, id) WHERE (cleared = false);

CREATE INDEX idx_job_run_lifecycle_events_run_created ON job_run_lifecycle_events USING btree (run_id, created_at DESC, id DESC);

CREATE INDEX idx_job_run_priority_events_latest ON job_run_priority_events USING btree (run_id, id DESC);

CREATE INDEX idx_job_run_queue_dequeue ON job_run_queue USING btree (priority DESC, created_at) INCLUDE (job_id, concurrency_key, scheduled_at, next_retry_at, job_max_concurrency, job_max_concurrency_per_key, job_enabled, job_paused);

CREATE INDEX idx_job_run_queue_queue_name ON job_run_queue USING btree (queue_name);

CREATE INDEX idx_job_run_queue_worker_routing ON job_run_queue USING btree (queue_name, priority DESC, created_at) WHERE (execution_mode = 'worker'::text);

CREATE INDEX idx_job_run_ready_events_latest ON job_run_ready_events USING btree (run_id, ready_generation, id DESC);

CREATE INDEX idx_job_run_state_lease_expiry ON job_run_state USING btree (lease_expires_at) WHERE (lease_expires_at IS NOT NULL);

CREATE INDEX idx_job_run_state_pgque_active_claim_counts ON job_run_state USING btree (job_id, concurrency_key, run_id, ready_generation) WHERE ((status = 'queued'::text) AND ((job_max_concurrency IS NOT NULL) OR (job_max_concurrency_per_key IS NOT NULL)));

CREATE INDEX idx_job_run_visibility_events_latest ON job_run_visibility_events USING btree (run_id, id DESC);

CREATE INDEX idx_job_runs_batch_id ON ONLY job_runs USING btree (batch_id) WHERE (batch_id IS NOT NULL);

CREATE INDEX idx_job_runs_continuation_of ON ONLY job_runs USING btree (continuation_of) WHERE (continuation_of IS NOT NULL);

CREATE INDEX idx_job_runs_execution_mode_managed ON ONLY job_runs USING btree (project_id, created_at DESC) WHERE (execution_mode = 'managed'::text);

CREATE INDEX idx_job_runs_history_archived_at ON job_runs_history USING btree (archived_at);

CREATE INDEX idx_job_runs_history_job_created ON job_runs_history USING btree (job_id, created_at DESC);

CREATE INDEX idx_job_runs_history_project_created ON job_runs_history USING btree (project_id, created_at DESC);

CREATE INDEX idx_job_runs_inflight_started ON ONLY job_runs USING btree (started_at) WHERE ((finished_at IS NULL) AND (started_at IS NOT NULL));

CREATE INDEX idx_job_runs_job_id_created ON ONLY job_runs USING btree (job_id, created_at DESC);

CREATE INDEX idx_job_runs_metadata_gin ON ONLY job_runs USING gin (metadata jsonb_path_ops);

CREATE INDEX idx_job_runs_parent_run_id_created_at ON ONLY job_runs USING btree (parent_run_id, created_at) WHERE (parent_run_id IS NOT NULL);

CREATE INDEX idx_job_runs_payload_gin ON ONLY job_runs USING gin (payload jsonb_path_ops) WHERE (payload IS NOT NULL);

CREATE INDEX idx_job_runs_queue_priority ON ONLY job_runs USING btree (priority DESC, created_at) WHERE (status = 'queued'::text);

CREATE INDEX idx_job_runs_tags_gin ON ONLY job_runs USING gin (tags jsonb_path_ops);

CREATE INDEX idx_outbox_claims_acked_updated ON outbox_claims USING btree (updated_at, outbox_id) WHERE (status = 'acked'::text);

CREATE INDEX idx_outbox_claims_lease_expiry ON outbox_claims USING btree (lease_expires_at) WHERE (status = 'leased'::text);

CREATE INDEX idx_outbox_claims_ready_created ON outbox_claims USING btree (created_at, outbox_id) WHERE (status = 'ready'::text);

CREATE INDEX idx_queue_entries_acked_cleanup ON queue_entries USING btree (acked_at, run_id) WHERE (status = 'acked'::text);

CREATE INDEX idx_queue_entries_claimable ON queue_entries USING btree (batch_id, priority DESC, run_created_at) WHERE (status = 'ready'::text);

CREATE INDEX idx_queue_entries_claimable_batch_order ON queue_entries USING btree (batch_id, priority DESC, run_created_at, run_id) WHERE (status = 'ready'::text);

CREATE INDEX idx_queue_entries_claimable_denorm ON queue_entries USING btree (batch_id, priority DESC, run_created_at, run_id) WHERE ((status = 'ready'::text) AND (run_status = 'queued'::text));

CREATE INDEX idx_queue_entries_claimable_http_denorm ON queue_entries USING btree (batch_id, priority DESC, run_created_at, run_id) WHERE ((status = 'ready'::text) AND (run_status = 'queued'::text) AND (execution_mode = 'http'::text));

CREATE INDEX idx_queue_entries_claimable_worker_denorm ON queue_entries USING btree (project_id, queue_name, environment_id, batch_id, priority DESC, run_created_at, run_id) WHERE ((status = 'ready'::text) AND (run_status = 'queued'::text) AND (execution_mode = 'worker'::text));

CREATE INDEX idx_queue_entries_lease_expiry ON queue_entries USING btree (lease_expires_at) WHERE (status = 'leased'::text);

CREATE INDEX idx_queue_entries_lease_expiry_denorm ON queue_entries USING btree (lease_expires_at) WHERE ((status = 'leased'::text) AND (run_status = 'queued'::text));

CREATE INDEX idx_queue_entries_leased_key_denorm ON queue_entries USING btree (job_id, concurrency_key, run_id) WHERE ((status = 'leased'::text) AND (run_status = 'queued'::text));

CREATE INDEX idx_queue_entries_unbatched ON queue_entries USING btree (available_at, run_created_at) WHERE ((status = 'ready'::text) AND (batch_id IS NULL));

CREATE INDEX idx_queue_entries_unbatched_denorm ON queue_entries USING btree (available_at, run_created_at, run_id) WHERE ((status = 'ready'::text) AND (run_status = 'queued'::text) AND (batch_id IS NULL));

CREATE INDEX idx_run_checkpoints_run_id_sequence ON run_checkpoints USING btree (run_id, sequence DESC);

CREATE INDEX idx_run_iterations_run_id ON run_iterations USING btree (run_id);

CREATE INDEX idx_run_outputs_run_id ON run_outputs USING btree (run_id);

CREATE INDEX idx_run_resource_snapshots_run ON run_resource_snapshots USING btree (run_id, created_at);

CREATE INDEX idx_runs_expires ON ONLY job_runs USING btree (expires_at) WHERE ((expires_at IS NOT NULL) AND (status = ANY (ARRAY['scheduled'::text, 'queued'::text])));

CREATE INDEX idx_runs_heartbeat ON ONLY job_runs USING btree (heartbeat_at) WHERE (status = 'running'::text);

CREATE INDEX idx_runs_idempotency ON ONLY job_runs USING btree (job_id, idempotency_key) WHERE (idempotency_key IS NOT NULL);

CREATE INDEX idx_runs_project_created ON ONLY job_runs USING btree (project_id, created_at DESC);

CREATE INDEX idx_runs_project_dead ON ONLY job_runs USING btree (project_id, finished_at DESC) WHERE (status = 'dead_letter'::text);

CREATE INDEX idx_runs_project_scheduled ON ONLY job_runs USING btree (project_id, scheduled_at) WHERE (status = 'scheduled'::text);

CREATE INDEX idx_runs_promoter ON ONLY job_runs USING btree (created_at) WHERE ((status = 'queued'::text) AND (priority < 1000));

CREATE INDEX idx_runs_queue ON ONLY job_runs USING btree (created_at) WHERE (status = 'queued'::text);

CREATE INDEX idx_runs_queue_covering ON ONLY job_runs USING btree (created_at) INCLUDE (job_id, priority, scheduled_at, next_retry_at) WHERE (status = 'queued'::text);

CREATE INDEX idx_runs_status_project_covering ON ONLY job_runs USING btree (project_id, status, created_at DESC) INCLUDE (job_id, priority, scheduled_at, next_retry_at);

CREATE INDEX idx_worker_tasks_assignment ON worker_tasks USING btree (id, worker_id, project_id, run_id, attempt, status);

CREATE INDEX idx_worker_tasks_open_run_owner ON worker_tasks USING btree (worker_id, project_id, run_id, assigned_at DESC) WHERE (status = ANY (ARRAY['assigned'::text, 'accepted'::text]));

CREATE INDEX idx_worker_tasks_project_worker ON worker_tasks USING btree (project_id, worker_id, status);

CREATE INDEX idx_worker_tasks_run ON worker_tasks USING btree (run_id);

CREATE INDEX idx_worker_tasks_worker ON worker_tasks USING btree (worker_id, status);

CREATE INDEX idx_workers_last_seen ON workers USING btree (last_seen_at);

CREATE INDEX idx_workers_project_queue ON workers USING btree (project_id, queue_name, status);

CREATE INDEX idx_workers_stream_lease_expires_at ON workers USING btree (stream_lease_expires_at);

CREATE INDEX job_runs_default_batch_id_idx ON job_runs_default USING btree (batch_id) WHERE (batch_id IS NOT NULL);

CREATE INDEX job_runs_default_continuation_of_idx ON job_runs_default USING btree (continuation_of) WHERE (continuation_of IS NOT NULL);

CREATE INDEX job_runs_default_created_at_idx ON job_runs_default USING btree (created_at) WHERE (status = 'queued'::text);

CREATE INDEX job_runs_default_created_at_idx1 ON job_runs_default USING btree (created_at) WHERE ((status = 'queued'::text) AND (priority < 1000));

CREATE INDEX job_runs_default_created_at_job_id_priority_scheduled_at_ne_idx ON job_runs_default USING btree (created_at) INCLUDE (job_id, priority, scheduled_at, next_retry_at) WHERE (status = 'queued'::text);

CREATE INDEX job_runs_default_expires_at_idx ON job_runs_default USING btree (expires_at) WHERE ((expires_at IS NOT NULL) AND (status = ANY (ARRAY['scheduled'::text, 'queued'::text])));

CREATE INDEX job_runs_default_heartbeat_at_idx ON job_runs_default USING btree (heartbeat_at) WHERE (status = 'running'::text);

CREATE INDEX job_runs_default_job_id_created_at_idx ON job_runs_default USING btree (job_id, created_at DESC);

CREATE INDEX job_runs_default_job_id_idempotency_key_idx ON job_runs_default USING btree (job_id, idempotency_key) WHERE (idempotency_key IS NOT NULL);

CREATE INDEX job_runs_default_metadata_idx ON job_runs_default USING gin (metadata jsonb_path_ops);

CREATE INDEX job_runs_default_parent_run_id_created_at_idx ON job_runs_default USING btree (parent_run_id, created_at) WHERE (parent_run_id IS NOT NULL);

CREATE INDEX job_runs_default_payload_idx ON job_runs_default USING gin (payload jsonb_path_ops) WHERE (payload IS NOT NULL);

CREATE INDEX job_runs_default_priority_created_at_idx ON job_runs_default USING btree (priority DESC, created_at) WHERE (status = 'queued'::text);

CREATE INDEX job_runs_default_project_id_created_at_idx ON job_runs_default USING btree (project_id, created_at DESC) WHERE (execution_mode = 'managed'::text);

CREATE INDEX job_runs_default_project_id_created_at_idx1 ON job_runs_default USING btree (project_id, created_at DESC);

CREATE INDEX job_runs_default_project_id_finished_at_idx ON job_runs_default USING btree (project_id, finished_at DESC) WHERE (status = 'dead_letter'::text);

CREATE INDEX job_runs_default_project_id_scheduled_at_idx ON job_runs_default USING btree (project_id, scheduled_at) WHERE (status = 'scheduled'::text);

CREATE INDEX job_runs_default_project_id_status_created_at_job_id_priori_idx ON job_runs_default USING btree (project_id, status, created_at DESC) INCLUDE (job_id, priority, scheduled_at, next_retry_at);

CREATE INDEX job_runs_default_started_at_idx1 ON job_runs_default USING btree (started_at) WHERE ((finished_at IS NULL) AND (started_at IS NOT NULL));

CREATE INDEX job_runs_default_tags_idx ON job_runs_default USING gin (tags jsonb_path_ops);

ALTER INDEX idx_outbox_history_consumed_at ATTACH PARTITION enqueue_outbox_history_default_consumed_at_idx;

ALTER INDEX enqueue_outbox_history_pkey ATTACH PARTITION enqueue_outbox_history_default_pkey;

ALTER INDEX idx_outbox_history_project ATTACH PARTITION enqueue_outbox_history_default_project_id_consumed_at_idx;

ALTER INDEX idx_outbox_history_quarantined ATTACH PARTITION enqueue_outbox_history_default_project_id_consumed_at_idx1;

ALTER INDEX idx_job_runs_batch_id ATTACH PARTITION job_runs_default_batch_id_idx;

ALTER INDEX idx_job_runs_continuation_of ATTACH PARTITION job_runs_default_continuation_of_idx;

ALTER INDEX idx_runs_queue ATTACH PARTITION job_runs_default_created_at_idx;

ALTER INDEX idx_runs_promoter ATTACH PARTITION job_runs_default_created_at_idx1;

ALTER INDEX idx_runs_queue_covering ATTACH PARTITION job_runs_default_created_at_job_id_priority_scheduled_at_ne_idx;

ALTER INDEX idx_runs_expires ATTACH PARTITION job_runs_default_expires_at_idx;

ALTER INDEX idx_runs_heartbeat ATTACH PARTITION job_runs_default_heartbeat_at_idx;

ALTER INDEX idx_job_runs_job_id_created ATTACH PARTITION job_runs_default_job_id_created_at_idx;

ALTER INDEX idx_runs_idempotency ATTACH PARTITION job_runs_default_job_id_idempotency_key_idx;

ALTER INDEX idx_job_runs_metadata_gin ATTACH PARTITION job_runs_default_metadata_idx;

ALTER INDEX idx_job_runs_parent_run_id_created_at ATTACH PARTITION job_runs_default_parent_run_id_created_at_idx;

ALTER INDEX idx_job_runs_payload_gin ATTACH PARTITION job_runs_default_payload_idx;

ALTER INDEX job_runs_pkey1 ATTACH PARTITION job_runs_default_pkey;

ALTER INDEX idx_job_runs_queue_priority ATTACH PARTITION job_runs_default_priority_created_at_idx;

ALTER INDEX idx_job_runs_execution_mode_managed ATTACH PARTITION job_runs_default_project_id_created_at_idx;

ALTER INDEX idx_runs_project_created ATTACH PARTITION job_runs_default_project_id_created_at_idx1;

ALTER INDEX idx_runs_project_dead ATTACH PARTITION job_runs_default_project_id_finished_at_idx;

ALTER INDEX idx_runs_project_scheduled ATTACH PARTITION job_runs_default_project_id_scheduled_at_idx;

ALTER INDEX idx_runs_status_project_covering ATTACH PARTITION job_runs_default_project_id_status_created_at_job_id_priori_idx;

ALTER INDEX idx_job_runs_inflight_started ATTACH PARTITION job_runs_default_started_at_idx1;

ALTER INDEX idx_job_runs_tags_gin ATTACH PARTITION job_runs_default_tags_idx;

DO $$
DECLARE
    start_date DATE;
    end_date DATE;
    partition_name TEXT;
BEGIN
    FOR i IN 0..3 LOOP
        start_date := DATE_TRUNC('month', CURRENT_DATE) + (i || ' months')::INTERVAL;
        end_date := start_date + '1 month'::INTERVAL;
        partition_name := 'job_runs_p' || TO_CHAR(start_date, 'YYYY_MM');
        EXECUTE format(
            'ALTER TABLE %1$I ADD CONSTRAINT %2$I PRIMARY KEY (id, created_at)',
            partition_name, partition_name || '_pkey'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (batch_id) WHERE (batch_id IS NOT NULL)',
            partition_name, partition_name || '_batch_id_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (continuation_of) WHERE (continuation_of IS NOT NULL)',
            partition_name, partition_name || '_continuation_of_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (created_at) WHERE (status = ''queued''::text)',
            partition_name, partition_name || '_created_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (created_at) WHERE ((status = ''queued''::text) AND (priority < 1000))',
            partition_name, partition_name || '_created_at_idx1'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (created_at) INCLUDE (job_id, priority, scheduled_at, next_retry_at) WHERE (status = ''queued''::text)',
            partition_name, partition_name || '_created_at_job_id_priority_scheduled_at_n_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (expires_at) WHERE ((expires_at IS NOT NULL) AND (status = ANY (ARRAY[''scheduled''::text, ''queued''::text])))',
            partition_name, partition_name || '_expires_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (heartbeat_at) WHERE (status = ''running''::text)',
            partition_name, partition_name || '_heartbeat_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (job_id, created_at DESC)',
            partition_name, partition_name || '_job_id_created_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (job_id, idempotency_key) WHERE (idempotency_key IS NOT NULL)',
            partition_name, partition_name || '_job_id_idempotency_key_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING gin (metadata jsonb_path_ops)',
            partition_name, partition_name || '_metadata_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (parent_run_id, created_at) WHERE (parent_run_id IS NOT NULL)',
            partition_name, partition_name || '_parent_run_id_created_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING gin (payload jsonb_path_ops) WHERE (payload IS NOT NULL)',
            partition_name, partition_name || '_payload_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (priority DESC, created_at) WHERE (status = ''queued''::text)',
            partition_name, partition_name || '_priority_created_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (project_id, created_at DESC) WHERE (execution_mode = ''managed''::text)',
            partition_name, partition_name || '_project_id_created_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (project_id, created_at DESC)',
            partition_name, partition_name || '_project_id_created_at_idx1'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (project_id, finished_at DESC) WHERE (status = ''dead_letter''::text)',
            partition_name, partition_name || '_project_id_finished_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (project_id, scheduled_at) WHERE (status = ''scheduled''::text)',
            partition_name, partition_name || '_project_id_scheduled_at_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (project_id, status, created_at DESC) INCLUDE (job_id, priority, scheduled_at, next_retry_at)',
            partition_name, partition_name || '_project_id_status_created_at_job_id_prior_idx'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING btree (started_at) WHERE ((finished_at IS NULL) AND (started_at IS NOT NULL))',
            partition_name, partition_name || '_started_at_idx1'
        );
        EXECUTE format(
            'CREATE INDEX %2$I ON %1$I USING gin (tags jsonb_path_ops)',
            partition_name, partition_name || '_tags_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_batch_id ATTACH PARTITION %2$I',
            partition_name, partition_name || '_batch_id_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_continuation_of ATTACH PARTITION %2$I',
            partition_name, partition_name || '_continuation_of_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_queue ATTACH PARTITION %2$I',
            partition_name, partition_name || '_created_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_promoter ATTACH PARTITION %2$I',
            partition_name, partition_name || '_created_at_idx1'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_queue_covering ATTACH PARTITION %2$I',
            partition_name, partition_name || '_created_at_job_id_priority_scheduled_at_n_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_expires ATTACH PARTITION %2$I',
            partition_name, partition_name || '_expires_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_heartbeat ATTACH PARTITION %2$I',
            partition_name, partition_name || '_heartbeat_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_job_id_created ATTACH PARTITION %2$I',
            partition_name, partition_name || '_job_id_created_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_idempotency ATTACH PARTITION %2$I',
            partition_name, partition_name || '_job_id_idempotency_key_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_metadata_gin ATTACH PARTITION %2$I',
            partition_name, partition_name || '_metadata_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_parent_run_id_created_at ATTACH PARTITION %2$I',
            partition_name, partition_name || '_parent_run_id_created_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_payload_gin ATTACH PARTITION %2$I',
            partition_name, partition_name || '_payload_idx'
        );
        EXECUTE format(
            'ALTER INDEX job_runs_pkey1 ATTACH PARTITION %2$I',
            partition_name, partition_name || '_pkey'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_queue_priority ATTACH PARTITION %2$I',
            partition_name, partition_name || '_priority_created_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_execution_mode_managed ATTACH PARTITION %2$I',
            partition_name, partition_name || '_project_id_created_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_project_created ATTACH PARTITION %2$I',
            partition_name, partition_name || '_project_id_created_at_idx1'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_project_dead ATTACH PARTITION %2$I',
            partition_name, partition_name || '_project_id_finished_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_project_scheduled ATTACH PARTITION %2$I',
            partition_name, partition_name || '_project_id_scheduled_at_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_runs_status_project_covering ATTACH PARTITION %2$I',
            partition_name, partition_name || '_project_id_status_created_at_job_id_prior_idx'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_inflight_started ATTACH PARTITION %2$I',
            partition_name, partition_name || '_started_at_idx1'
        );
        EXECUTE format(
            'ALTER INDEX idx_job_runs_tags_gin ATTACH PARTITION %2$I',
            partition_name, partition_name || '_tags_idx'
        );
    END LOOP;
END $$;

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

CREATE FUNCTION strait_run_retry_blocked(p_run_id uuid) RETURNS boolean
    LANGUAGE sql STABLE
    AS $$
    SELECT EXISTS (
        SELECT 1
        FROM job_retries r
        WHERE r.run_id = p_run_id
          AND r.cleared = FALSE
          AND r.next_retry_at > NOW()
          AND NOT EXISTS (
              SELECT 1
              FROM job_retries newer
              WHERE newer.run_id = r.run_id
                AND newer.id > r.id
          )
    );
$$;

CREATE VIEW job_run_read_state AS
 SELECT s.run_id,
    s.project_id,
    s.job_id,
        CASE
            WHEN (t.run_id IS NOT NULL) THEN t.status
            WHEN ((c.run_id IS NOT NULL) AND ((s.status = ANY (ARRAY['queued'::text, 'scheduled'::text])) OR ((s.status = 'paused'::text) AND (ready.reason = 'paused_resume'::text)))) THEN 'running'::text
            WHEN ((ready.reason = ANY (ARRAY['delayed_due'::text, 'worker_recovered'::text])) AND (s.status = 'scheduled'::text)) THEN 'queued'::text
            WHEN ((ready.reason = 'paused_resume'::text) AND (s.status = 'paused'::text)) THEN 'queued'::text
            ELSE s.status
        END AS status,
        CASE
            WHEN (t.run_id IS NOT NULL) THEN t.attempt
            WHEN (c.run_id IS NOT NULL) THEN c.attempt
            ELSE COALESCE(ready.attempt, s.attempt)
        END AS attempt,
        CASE
            WHEN (t.run_id IS NULL) THEN COALESCE(priority.priority, s.priority)
            ELSE t.priority
        END AS priority,
        CASE
            WHEN (t.run_id IS NULL) THEN s.scheduled_at
            ELSE t.scheduled_at
        END AS scheduled_at,
        CASE
            WHEN (t.run_id IS NOT NULL) THEN t.started_at
            WHEN (c.run_id IS NOT NULL) THEN c.started_at
            WHEN (ready.reason = 'retry_ready'::text) THEN NULL::timestamp with time zone
            ELSE s.started_at
        END AS started_at,
        CASE
            WHEN (t.run_id IS NOT NULL) THEN t.finished_at
            WHEN (ready.reason = 'retry_ready'::text) THEN NULL::timestamp with time zone
            ELSE s.finished_at
        END AS finished_at,
        CASE
            WHEN (t.run_id IS NOT NULL) THEN t.heartbeat_at
            WHEN (ready.reason = 'retry_ready'::text) THEN NULL::timestamp with time zone
            ELSE s.heartbeat_at
        END AS heartbeat_at,
        CASE
            WHEN (t.run_id IS NOT NULL) THEN t.next_retry_at
            WHEN (ready.reason = 'retry_ready'::text) THEN NULL::timestamp with time zone
            ELSE s.next_retry_at
        END AS next_retry_at,
        CASE
            WHEN (t.run_id IS NULL) THEN s.expires_at
            ELSE t.expires_at
        END AS expires_at,
        CASE
            WHEN (t.run_id IS NULL) THEN s.concurrency_key
            ELSE t.concurrency_key
        END AS concurrency_key,
        CASE
            WHEN (t.run_id IS NULL) THEN s.execution_mode
            ELSE t.execution_mode
        END AS execution_mode,
        CASE
            WHEN (t.run_id IS NULL) THEN s.queue_name
            ELSE t.queue_name
        END AS queue_name,
        CASE
            WHEN (t.run_id IS NULL) THEN s.environment_id
            ELSE t.environment_id
        END AS environment_id,
        CASE
            WHEN (t.run_id IS NULL) THEN s.job_enabled
            ELSE t.job_enabled
        END AS job_enabled,
        CASE
            WHEN (t.run_id IS NULL) THEN s.job_paused
            ELSE t.job_paused
        END AS job_paused,
        CASE
            WHEN (t.run_id IS NULL) THEN s.job_max_concurrency
            ELSE t.job_max_concurrency
        END AS job_max_concurrency,
        CASE
            WHEN (t.run_id IS NULL) THEN s.job_max_concurrency_per_key
            ELSE t.job_max_concurrency_per_key
        END AS job_max_concurrency_per_key,
    NULL::text AS lease_owner,
    NULL::timestamp with time zone AS lease_expires_at,
        CASE
            WHEN (t.run_id IS NULL) THEN s.ready_generation
            ELSE t.ready_generation
        END AS ready_generation,
        CASE
            WHEN (t.run_id IS NOT NULL) THEN t.updated_at
            ELSE GREATEST(s.updated_at, COALESCE(c.started_at, s.updated_at), COALESCE(ready.created_at, s.updated_at), COALESCE(priority.created_at, s.updated_at))
        END AS updated_at,
        CASE
            WHEN (t.run_id IS NULL) THEN s.failure_reason
            ELSE t.failure_reason
        END AS failure_reason
   FROM ((((job_run_state s
     LEFT JOIN LATERAL ( SELECT e.run_id,
            e.attempt,
            e.reason,
            e.created_at
           FROM job_run_ready_events e
          WHERE ((e.run_id = s.run_id) AND (e.ready_generation = s.ready_generation))
          ORDER BY e.id DESC
         LIMIT 1) ready ON (true))
     LEFT JOIN LATERAL ( SELECT e.priority,
            e.created_at
           FROM job_run_priority_events e
          WHERE (e.run_id = s.run_id)
          ORDER BY e.id DESC
         LIMIT 1) priority ON (true))
     LEFT JOIN job_run_active_claims c ON (((c.run_id = s.run_id) AND (c.ready_generation = s.ready_generation))))
     LEFT JOIN job_run_terminal_state t ON ((t.run_id = s.run_id)))
UNION ALL
 SELECT t.run_id,
    t.project_id,
    t.job_id,
    t.status,
    t.attempt,
    t.priority,
    t.scheduled_at,
    t.started_at,
    t.finished_at,
    t.heartbeat_at,
    t.next_retry_at,
    t.expires_at,
    t.concurrency_key,
    t.execution_mode,
    t.queue_name,
    t.environment_id,
    t.job_enabled,
    t.job_paused,
    t.job_max_concurrency,
    t.job_max_concurrency_per_key,
    NULL::text AS lease_owner,
    NULL::timestamp with time zone AS lease_expires_at,
    t.ready_generation,
    t.updated_at,
    t.failure_reason
   FROM job_run_terminal_state t
  WHERE (NOT (EXISTS ( SELECT 1
           FROM job_run_state s
          WHERE (s.run_id = t.run_id))));

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON job_runs FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER job_run_state_active_counts_trg AFTER INSERT OR DELETE OR UPDATE ON job_run_state FOR EACH ROW EXECUTE FUNCTION job_active_counts_apply();

CREATE TRIGGER job_run_terminal_state_cleanup_ephemeral_trg AFTER INSERT ON job_run_terminal_state FOR EACH ROW EXECUTE FUNCTION cleanup_terminal_run_ephemeral_queue();

CREATE TRIGGER job_runs_dlq_counts_trg AFTER INSERT OR DELETE OR UPDATE ON job_runs FOR EACH ROW EXECUTE FUNCTION dlq_counts_apply();

CREATE TRIGGER job_runs_seed_job_config_trg BEFORE INSERT ON job_runs FOR EACH ROW EXECUTE FUNCTION seed_job_config_on_insert();

CREATE TRIGGER trg_job_runs_claim_queue_sync AFTER INSERT OR DELETE ON job_runs FOR EACH ROW EXECUTE FUNCTION trg_job_runs_sync_claim_queue();

CREATE TRIGGER trg_job_runs_claim_queue_sync_update AFTER UPDATE ON job_runs FOR EACH ROW WHEN ((((old.status IS DISTINCT FROM new.status) AND ((old.status = ANY (ARRAY['queued'::text, 'scheduled'::text])) OR (new.status = ANY (ARRAY['queued'::text, 'scheduled'::text])))) OR ((new.status = ANY (ARRAY['queued'::text, 'scheduled'::text])) AND ((old.priority IS DISTINCT FROM new.priority) OR (old.scheduled_at IS DISTINCT FROM new.scheduled_at) OR (old.next_retry_at IS DISTINCT FROM new.next_retry_at) OR (old.concurrency_key IS DISTINCT FROM new.concurrency_key))))) EXECUTE FUNCTION trg_job_runs_sync_claim_queue();

CREATE TRIGGER trg_job_runs_queue_wake_insert_notify AFTER INSERT ON job_runs REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION notify_queue_wake_insert_stmt();

CREATE TRIGGER trg_job_runs_queue_wake_update_notify AFTER UPDATE ON job_runs REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION notify_queue_wake_update_stmt();

CREATE TRIGGER trg_job_runs_state_sync_delete AFTER DELETE ON job_runs FOR EACH ROW EXECUTE FUNCTION sync_job_run_state_from_job_runs();

CREATE TRIGGER trg_job_runs_state_sync_insert AFTER INSERT ON job_runs FOR EACH ROW EXECUTE FUNCTION sync_job_run_state_from_job_runs();

CREATE TRIGGER trg_job_runs_state_sync_update AFTER UPDATE OF status, failure_reason, attempt, priority, scheduled_at, started_at, finished_at, heartbeat_at, next_retry_at, expires_at, concurrency_key, execution_mode, queue_name, job_enabled, job_paused, job_max_concurrency, job_max_concurrency_per_key ON job_runs FOR EACH ROW EXECUTE FUNCTION sync_job_run_state_from_job_runs();

CREATE TRIGGER trg_outbox_claim_sync_on_insert AFTER INSERT ON enqueue_outbox FOR EACH ROW EXECUTE FUNCTION outbox_claim_sync_on_insert();

CREATE TRIGGER trg_queue_entries_claimable_wake_insert_notify AFTER INSERT ON queue_entries REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION notify_queue_entries_claimable_insert_stmt();

CREATE TRIGGER trg_queue_entries_claimable_wake_update_notify AFTER UPDATE ON queue_entries REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION notify_queue_entries_claimable_update_stmt();

CREATE TRIGGER trg_queue_entry_ack_on_run_status AFTER UPDATE OF status ON job_runs FOR EACH ROW EXECUTE FUNCTION queue_entry_ack_on_run_status();

CREATE TRIGGER trg_queue_entry_sync_on_queued_status AFTER INSERT OR UPDATE OF status, scheduled_at, next_retry_at, priority, job_id, project_id, created_at, concurrency_key, job_enabled, job_paused, job_max_concurrency, job_max_concurrency_per_key, execution_mode, queue_name ON job_runs FOR EACH ROW EXECUTE FUNCTION queue_entry_sync_on_queued_status();

ALTER TABLE ONLY batch_buffer
    ADD CONSTRAINT batch_buffer_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY batch_operations
    ADD CONSTRAINT batch_operations_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id);

ALTER TABLE ONLY debounce_pending
    ADD CONSTRAINT debounce_pending_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE job_runs
    ADD CONSTRAINT job_runs_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES batch_operations(id);

ALTER TABLE job_runs
    ADD CONSTRAINT job_runs_job_id_fkey1 FOREIGN KEY (job_id) REFERENCES jobs(id);

ALTER TABLE ONLY outbox_claims
    ADD CONSTRAINT outbox_claims_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES outbox_batches(id) ON DELETE SET NULL;

ALTER TABLE ONLY queue_batch_ticks
    ADD CONSTRAINT queue_batch_ticks_batch_id_fkey FOREIGN KEY (batch_id) REFERENCES queue_batches(id) ON DELETE SET NULL;

ALTER TABLE ONLY worker_tasks
    ADD CONSTRAINT worker_tasks_worker_project_fkey FOREIGN KEY (project_id, worker_id) REFERENCES workers(project_id, id) ON DELETE CASCADE;

-- Both counters start past 1, so 0 and 1 never name a batch or a run cache version.
SELECT setval('queue_batch_id_seq', 1, true);
SELECT setval('job_run_cache_version_seq', 1, true);

COMMENT ON COLUMN job_runs.visible_until IS 'Soft-delete marker. NULL means visible. When set, the row is hidden from user-facing listings but still physically present until pg_partman drops the containing partition.';

COMMENT ON TABLE strait_pgque_ready_events IS 'Records pgque ready emits by run generation so the claim reconciler can repair stranded runs without repeatedly duplicating backlog events.';

COMMENT ON TABLE strait_pgque_routes IS 'Maps Strait queue routes to PgQue physical queue names. PgQue stores ready events; Strait owns run state and execution ownership.';
