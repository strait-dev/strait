-- fed_seq is the last feed row fed to the drain's project. A claim reads only the drains where it
-- is past last_seq, so its cost follows the drains with something to send
-- (specs/logdrainpending).
ALTER TABLE log_drain_cursors ADD COLUMN fed_seq bigint DEFAULT 0 NOT NULL;

-- An empty project id lets a migration role that row level security applies to see every
-- project's drains.
SELECT set_config('app.current_project_id', '', true);

INSERT INTO log_drain_cursors (project_id, drain_id, fed_seq)
SELECT d.project_id, d.id, max(f.seq)
FROM log_drains d
JOIN log_drain_feed f ON f.project_id = d.project_id AND f.created_at >= d.created_at
GROUP BY d.project_id, d.id
ON CONFLICT (project_id, drain_id) DO UPDATE SET fed_seq = EXCLUDED.fed_seq;
