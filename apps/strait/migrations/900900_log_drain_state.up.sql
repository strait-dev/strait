-- What a drain's endpoint last did. failing_since is the first failed send since the last accepted batch, and
-- working_since the first accepted batch since the last failed one; a claim moves both forward when the batch
-- waited for Strait (specs/logdrain). stopped_at is set when Strait turned the drain off because it kept failing.
ALTER TABLE log_drain_cursors
    ADD COLUMN failing_since timestamp with time zone,
    ADD COLUMN working_since timestamp with time zone,
    ADD COLUMN stopped_at timestamp with time zone,
    ADD COLUMN last_error text,
    ADD COLUMN last_error_at timestamp with time zone;

-- Both settings let a migration role that row level security applies to see every project's drains.
SELECT set_config('app.current_project_id', '', true), set_config('app.platform_scope', 'on', true);

-- drain_type was stored and never read: every drain got the generic shape. It now picks the shape, so a drain
-- that exists keeps the one it has until somebody changes its type.
DO $$
DECLARE
    stale record;
BEGIN
    FOR stale IN SELECT id, project_id, drain_type FROM log_drains WHERE drain_type <> 'http' LOOP
        RAISE WARNING 'log drain % of project % had drain_type %, which had no effect; it is http now',
            stale.id, stale.project_id, stale.drain_type;
    END LOOP;
END
$$;
UPDATE log_drains SET drain_type = 'http' WHERE drain_type <> 'http';
