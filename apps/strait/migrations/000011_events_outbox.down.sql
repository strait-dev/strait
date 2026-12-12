-- Reverses 000011_events_outbox.up.sql.
DROP TRIGGER IF EXISTS event_capture_insert ON workflow_runs;
DROP TRIGGER IF EXISTS event_capture_update ON workflow_runs;
DROP TRIGGER IF EXISTS event_capture_delete ON workflow_runs;
DROP TRIGGER IF EXISTS event_capture_insert ON workflow_step_runs;
DROP TRIGGER IF EXISTS event_capture_update ON workflow_step_runs;
DROP TRIGGER IF EXISTS event_capture_delete ON workflow_step_runs;
DROP TRIGGER IF EXISTS event_capture_insert ON event_triggers;
DROP TRIGGER IF EXISTS event_capture_update ON event_triggers;
DROP TRIGGER IF EXISTS event_capture_delete ON event_triggers;
DROP TRIGGER IF EXISTS event_capture_insert ON api_keys;
DROP TRIGGER IF EXISTS event_capture_update ON api_keys;
DROP TRIGGER IF EXISTS event_capture_delete ON api_keys;
DROP TRIGGER IF EXISTS event_capture_insert ON project_roles;
DROP TRIGGER IF EXISTS event_capture_update ON project_roles;
DROP TRIGGER IF EXISTS event_capture_delete ON project_roles;
DROP TRIGGER IF EXISTS event_capture_insert ON project_member_roles;
DROP TRIGGER IF EXISTS event_capture_update ON project_member_roles;
DROP TRIGGER IF EXISTS event_capture_delete ON project_member_roles;
DROP TRIGGER IF EXISTS event_capture_insert ON resource_policies;
DROP TRIGGER IF EXISTS event_capture_update ON resource_policies;
DROP TRIGGER IF EXISTS event_capture_delete ON resource_policies;
DROP TRIGGER IF EXISTS event_capture_insert ON tag_policies;
DROP TRIGGER IF EXISTS event_capture_update ON tag_policies;
DROP TRIGGER IF EXISTS event_capture_delete ON tag_policies;
DROP TRIGGER IF EXISTS event_capture_insert ON project_settings;
DROP TRIGGER IF EXISTS event_capture_update ON project_settings;
DROP TRIGGER IF EXISTS event_capture_delete ON project_settings;
DROP TRIGGER IF EXISTS domain_capture_insert ON projects;
DROP TRIGGER IF EXISTS domain_capture_update ON projects;
DROP TRIGGER IF EXISTS domain_capture_insert ON environments;
DROP TRIGGER IF EXISTS domain_capture_update ON environments;
DROP TRIGGER IF EXISTS domain_capture_delete ON environments;
DROP TRIGGER IF EXISTS domain_capture_insert ON secrets;
DROP TRIGGER IF EXISTS domain_capture_update ON secrets;
DROP TRIGGER IF EXISTS domain_capture_delete ON secrets;
DROP TRIGGER IF EXISTS domain_capture_insert ON connections;
DROP TRIGGER IF EXISTS domain_capture_update ON connections;
DROP TRIGGER IF EXISTS domain_capture_delete ON connections;
DROP TRIGGER IF EXISTS domain_capture_insert ON project_member_roles;
DROP TRIGGER IF EXISTS domain_capture_update ON project_member_roles;
DROP TRIGGER IF EXISTS domain_capture_delete ON project_member_roles;
DROP TRIGGER IF EXISTS domain_capture_insert ON api_keys;
DROP TRIGGER IF EXISTS domain_capture_update ON api_keys;
DROP TRIGGER IF EXISTS domain_capture_insert ON project_roles;
DROP TRIGGER IF EXISTS domain_capture_update ON project_roles;
DROP TRIGGER IF EXISTS domain_capture_delete ON project_roles;
DROP TRIGGER IF EXISTS domain_capture_insert ON project_settings;
DROP TRIGGER IF EXISTS domain_capture_update ON project_settings;
DROP TRIGGER IF EXISTS event_capture_insert ON jobs;
DROP TRIGGER IF EXISTS event_capture_update ON jobs;
DROP TRIGGER IF EXISTS event_capture_delete ON jobs;
DROP TRIGGER IF EXISTS event_capture_insert ON job_dependencies;
DROP TRIGGER IF EXISTS event_capture_update ON job_dependencies;
DROP TRIGGER IF EXISTS event_capture_delete ON job_dependencies;

DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_purge') THEN
        REVOKE USAGE ON SCHEMA public FROM strait_purge;
        REVOKE EXECUTE ON FUNCTION record_purge_project(uuid, bigint) FROM strait_purge;
        REVOKE INSERT ON record_entries, event_outbox FROM strait_purge;
        REVOKE SELECT, INSERT, UPDATE ON record_heads FROM strait_purge;
        REVOKE SELECT, INSERT ON audit_signing_keys FROM strait_purge;
    END IF;
END $$;

DROP TABLE IF EXISTS event_outbox, event_outbox_relay, event_export_dead;

DROP FUNCTION IF EXISTS
    capture_project_change(),
    capture_environment_change(),
    capture_secret_change(),
    capture_connection_change(),
    capture_member_change(),
    capture_api_key_domain_change(),
    capture_role_change(),
    capture_project_settings_change(),
    notify_event_outbox(),
    capture_workflow_run(),
    capture_workflow_step_run(),
    capture_event_trigger(),
    capture_cache_change(),
    capture_api_key_change(),
    capture_job_dependency_change(),
    event_outbox_add_partition(date, uuid, uuid),
    enqueue_outbox_history_add_partition(date),
    outbox_drop_partition(text),
    strait_grant_app_role(name),
    strait_setup_dashboard_role(name);
