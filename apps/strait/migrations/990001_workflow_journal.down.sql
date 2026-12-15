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
    PERFORM queue_grant_app_role(p_role);
    PERFORM record_restrict_role(p_role);
END;
$$;

DROP TABLE workflow_run_steps;
DROP FUNCTION workflow_run_steps_add_partition(date, uuid, uuid);
DROP FUNCTION workflow_run_steps_drop_partition(text);
ALTER TABLE run_attempts DROP COLUMN pause_requested, DROP COLUMN waits_resolved, DROP COLUMN saved_steps;
