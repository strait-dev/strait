CREATE OR REPLACE FUNCTION event_outbox_add_partition(p_day date, p_from uuid, p_to uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.event_outbox FOR VALUES FROM (%L) TO (%L) '
        'WITH (fillfactor=50, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02)',
        'event_outbox_p' || to_char(p_day, 'YYYYMMDD'), p_from, p_to);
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
END;
$$;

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
        EXECUTE format('DROP POLICY IF EXISTS tenant_isolation ON public.%I', part);
        EXECUTE format('ALTER TABLE public.%I NO FORCE ROW LEVEL SECURITY', part);
        EXECUTE format('ALTER TABLE public.%I DISABLE ROW LEVEL SECURITY', part);
    END LOOP;
END
$$;

DROP FUNCTION fence_partition(text);
