ALTER TABLE project_settings
    DROP CONSTRAINT project_settings_workflow_limits_check,
    ADD CONSTRAINT project_settings_workflow_limits_check CHECK (
        workflow_max_steps BETWEEN 1 AND 10000 AND workflow_max_branches BETWEEN 1 AND 1000
        AND workflow_cleanup_timeout_secs BETWEEN 60 AND 3600) NOT VALID;
