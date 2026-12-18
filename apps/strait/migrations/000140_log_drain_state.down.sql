ALTER TABLE log_drain_cursors
    DROP COLUMN last_error_at,
    DROP COLUMN last_error,
    DROP COLUMN stopped_at,
    DROP COLUMN working_since,
    DROP COLUMN failing_since;
