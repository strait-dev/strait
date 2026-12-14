ALTER TABLE project_settings
    DROP CONSTRAINT project_settings_gateway_limits_check,
    DROP COLUMN max_workers,
    DROP COLUMN max_workers_per_key,
    DROP COLUMN worker_messages_per_second,
    DROP COLUMN serve_callbacks_per_second;
