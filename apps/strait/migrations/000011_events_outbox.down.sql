-- Reverses 000011_events_outbox.up.sql.
DROP TRIGGER IF EXISTS event_capture_insert ON job_runs;
DROP TRIGGER IF EXISTS event_capture_delete ON job_runs;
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
DROP TRIGGER IF EXISTS domain_capture_insert ON project_settings;
DROP TRIGGER IF EXISTS domain_capture_update ON project_settings;
DROP TRIGGER IF EXISTS event_capture_insert ON jobs;
DROP TRIGGER IF EXISTS event_capture_update ON jobs;
DROP TRIGGER IF EXISTS event_capture_delete ON jobs;
DROP TRIGGER IF EXISTS event_capture_insert ON job_dependencies;
DROP TRIGGER IF EXISTS event_capture_update ON job_dependencies;
DROP TRIGGER IF EXISTS event_capture_delete ON job_dependencies;
DROP TRIGGER IF EXISTS event_capture_update ON job_run_state;
DROP TRIGGER IF EXISTS event_capture_insert ON job_run_active_claims;
DROP TRIGGER IF EXISTS event_capture_insert ON job_run_terminal_state;

DROP TABLE IF EXISTS event_outbox, event_outbox_relay, event_export_dead;

DROP FUNCTION IF EXISTS
    capture_project_change(),
    capture_environment_change(),
    capture_secret_change(),
    capture_connection_change(),
    capture_member_change(),
    capture_project_settings_change(),
    notify_event_outbox(),
    capture_job_run_created(),
    capture_job_run_deleted(),
    capture_job_run_state_moved(),
    capture_job_run_claimed(),
    capture_job_run_finished(),
    capture_workflow_run(),
    capture_workflow_step_run(),
    capture_event_trigger(),
    capture_cache_change(),
    capture_api_key_change(),
    capture_job_dependency_change();
