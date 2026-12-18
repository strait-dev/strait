-- A partition does not inherit the row level security of its table: a statement that names the partition meets only the
-- partition's own policies. The application role has the rights of every table on each partition, so each partition
-- carries the policy of its table.
CREATE FUNCTION fence_partition(p_name text) RETURNS void
    LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM pg_policy
        WHERE polrelid = format('public.%I', p_name)::regclass AND polname = 'tenant_isolation'
    ) THEN
        RETURN;
    END IF;
    EXECUTE format('ALTER TABLE public.%I ENABLE ROW LEVEL SECURITY', p_name);
    EXECUTE format('ALTER TABLE public.%I FORCE ROW LEVEL SECURITY', p_name);
    EXECUTE format('CREATE POLICY tenant_isolation ON public.%I '
        'USING (((project_id = public.rls_project_id()) OR public.rls_platform()))', p_name);
END;
$$;
REVOKE ALL ON FUNCTION fence_partition(text) FROM PUBLIC;

-- As before, and the new partition gets its policy in the same transaction.
CREATE OR REPLACE FUNCTION event_outbox_add_partition(p_day date, p_from uuid, p_to uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.event_outbox FOR VALUES FROM (%L) TO (%L) '
        'WITH (fillfactor=50, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02)',
        'event_outbox_p' || to_char(p_day, 'YYYYMMDD'), p_from, p_to);
    PERFORM public.fence_partition('event_outbox_p' || to_char(p_day, 'YYYYMMDD'));
END;
$$;

CREATE OR REPLACE FUNCTION enqueue_outbox_history_add_partition(p_month date) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
DECLARE
    first date := date_trunc('month', p_month::timestamp)::date;
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.enqueue_outbox_history FOR VALUES FROM (%L) TO (%L)',
        'enqueue_outbox_history_p' || to_char(first, 'YYYY_MM'),
        to_char(first, 'YYYY-MM-DD'), to_char(first + interval '1 month', 'YYYY-MM-DD'));
    PERFORM public.fence_partition('enqueue_outbox_history_p' || to_char(first, 'YYYY_MM'));
END;
$$;

CREATE OR REPLACE FUNCTION workflow_run_steps_add_partition(p_day date, p_from uuid, p_to uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.workflow_run_steps FOR VALUES FROM (%L) TO (%L) '
        'WITH (fillfactor=90, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02, autovacuum_vacuum_insert_scale_factor=0.05)',
        'workflow_run_steps_p' || to_char(p_day, 'YYYYMMDD'), p_from, p_to);
    PERFORM public.fence_partition('workflow_run_steps_p' || to_char(p_day, 'YYYYMMDD'));
END;
$$;

-- The partitions that exist already.
DO $$
DECLARE
    part text;
BEGIN
    FOR part IN
        SELECT c.relname
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        WHERE i.inhparent IN ('public.event_outbox'::regclass, 'public.enqueue_outbox_history'::regclass,
            'public.workflow_run_steps'::regclass)
        ORDER BY c.relname
    LOOP
        PERFORM fence_partition(part);
    END LOOP;
END
$$;
