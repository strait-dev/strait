-- Limits of one project at the worker gateway and on serve() callbacks. NULL leaves the value to
-- USAGE_LIMITS and then to the built-in default.
ALTER TABLE project_settings
    ADD COLUMN max_workers integer,
    ADD COLUMN max_workers_per_key integer,
    ADD COLUMN worker_messages_per_second integer,
    ADD COLUMN serve_callbacks_per_second integer;

ALTER TABLE project_settings
    ADD CONSTRAINT project_settings_gateway_limits_check CHECK (
        max_workers >= 1 AND max_workers_per_key >= 1
        AND worker_messages_per_second >= 1 AND serve_callbacks_per_second >= 1) NOT VALID;
ALTER TABLE project_settings VALIDATE CONSTRAINT project_settings_gateway_limits_check;
