-- What a call learns from the reply to a save. Both are written by a transaction that locks the open attempt,
-- so a save, which locks it too, reads them as they are, and no index names them. saved_steps says the claim of
-- the attempt saved a step, so a call that ends without saving any counts against the run.
ALTER TABLE run_attempts
    ADD COLUMN pause_requested boolean DEFAULT false NOT NULL,
    ADD COLUMN waits_resolved integer DEFAULT 0 NOT NULL,
    ADD COLUMN saved_steps boolean DEFAULT false NOT NULL;

-- The journal of a workflow run: one row for each step its code reached. A call reads all of it and
-- walks the function over it.
--
-- The rows of one run are read and written by the primary key alone, and no index names any other column.
-- The table has one partition for each day of run ids, so the steps of old runs go by dropping a day.
-- A policy on the parent does not hold a statement that names a partition, so the server names only the parent.
CREATE TABLE workflow_run_steps (
    run_id uuid NOT NULL,
    -- The first 16 bytes of a SHA-256 over branch, name and counter.
    step_key uuid NOT NULL,
    project_id uuid NOT NULL,
    counter integer NOT NULL,
    attempt integer DEFAULT 1 NOT NULL,
    saved_claim bigint NOT NULL,
    saved_at timestamp with time zone DEFAULT now() NOT NULL,
    -- When the first try of the step began.
    started_at timestamp with time zone,
    -- When the first try failed, which the end of the tries of a step may count from.
    first_failed_at timestamp with time zone,
    next_try_at timestamp with time zone,
    -- The number of the wait among those of its run that resolved.
    resolved_seq integer,
    -- The place of a defer among the cleanups of its run.
    defer_order integer,
    -- Bytes of result, so a page of the journal can be cut without reading the results.
    result_size integer DEFAULT 0 NOT NULL,
    timed_out boolean DEFAULT false NOT NULL,
    child_run_id uuid,
    branch text NOT NULL,
    name text NOT NULL,
    kind text NOT NULL,
    state text NOT NULL,
    -- The label of the branch that decided an all, a race or a select.
    decided_by text,
    error json,
    result_ref json,
    -- json and not jsonb: a call must get the bytes the first one saved.
    result json,
    CONSTRAINT workflow_run_steps_pkey PRIMARY KEY (run_id, step_key),
    CONSTRAINT workflow_run_steps_state_check CHECK (state = ANY (ARRAY['running'::text, 'waiting'::text, 'completed'::text, 'failed'::text]))
)
PARTITION BY RANGE (run_id);

-- Rows land here only when no day partition covers their run id.
CREATE TABLE workflow_run_steps_default PARTITION OF workflow_run_steps DEFAULT
WITH (fillfactor=90, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02, autovacuum_vacuum_insert_scale_factor=0.05);

-- The application role owns no table and may create none, so the server adds and removes days with these.
-- Each builds the name itself or accepts only a dated one.
CREATE FUNCTION workflow_run_steps_add_partition(p_day date, p_from uuid, p_to uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.workflow_run_steps FOR VALUES FROM (%L) TO (%L) '
        'WITH (fillfactor=90, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02, autovacuum_vacuum_insert_scale_factor=0.05)',
        'workflow_run_steps_p' || to_char(p_day, 'YYYYMMDD'), p_from, p_to);
END;
$$;

CREATE FUNCTION workflow_run_steps_drop_partition(p_name text) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    IF p_name !~ '^workflow_run_steps_p[0-9]{8}$' OR NOT EXISTS (
        SELECT 1 FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        WHERE c.relname = p_name AND c.relnamespace = 'public'::regnamespace
          AND i.inhparent = 'public.workflow_run_steps'::regclass
    ) THEN
        RAISE EXCEPTION 'drop partition: % is not a day of workflow_run_steps', p_name
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    EXECUTE format('DROP TABLE public.%I', p_name);
END;
$$;

REVOKE ALL ON FUNCTION workflow_run_steps_add_partition(date, uuid, uuid), workflow_run_steps_drop_partition(text) FROM PUBLIC;

-- The first days. The server creates the later ones ahead of time.
DO $$
DECLARE
    day date;
    lower_ms bigint;
BEGIN
    FOR day IN
        SELECT generate_series(
            (now() AT TIME ZONE 'UTC')::date - 1,
            (now() AT TIME ZONE 'UTC')::date + 7,
            interval '1 day')::date
    LOOP
        lower_ms := (extract(epoch FROM day::timestamp AT TIME ZONE 'UTC') * 1000)::bigint;
        PERFORM workflow_run_steps_add_partition(day,
            (lpad(to_hex(lower_ms), 12, '0') || repeat('0', 20))::uuid,
            (lpad(to_hex(lower_ms + 86400000), 12, '0') || repeat('0', 20))::uuid);
    END LOOP;
END
$$;

ALTER TABLE workflow_run_steps ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_run_steps FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_run_steps USING (((project_id = rls_project_id()) OR rls_platform()));

-- As before, with the two functions above.
CREATE OR REPLACE FUNCTION strait_grant_app_role(p_role name) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', p_role);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %I', p_role);
    EXECUTE format('GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO %I', p_role);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %I', p_role);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO %I', p_role);
    -- The server reads the migration version and never writes it.
    IF to_regclass('public.strait_migrations') IS NOT NULL THEN
        EXECUTE format('REVOKE INSERT, UPDATE, DELETE ON public.strait_migrations FROM %I', p_role);
    END IF;
    -- Index maintenance rebuilds indexes of these two.
    EXECUTE format('GRANT MAINTAIN ON runs, webhook_deliveries TO %I', p_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION event_outbox_add_partition(date, uuid, uuid), '
        'enqueue_outbox_history_add_partition(date), outbox_drop_partition(text) TO %I', p_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION workflow_run_steps_add_partition(date, uuid, uuid), '
        'workflow_run_steps_drop_partition(text) TO %I', p_role);
    PERFORM queue_grant_app_role(p_role);
    PERFORM record_restrict_role(p_role);
END;
$$;
