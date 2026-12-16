-- How many events each project keeps stored, for the stored_events usage limit (design 8.4): the sweep keeps
-- every event an open workflow run may still take, so a project's events are bounded by this limit and not by
-- their retention alone. A count over events would read up to the whole limit on every send, so the count is
-- kept here by the statements that insert and delete events.
--
-- A project has up to 16 rows, one for each slot. A statement adds to the slot of its backend, so sends of one
-- project on different connections rarely wait for each other on one row. The sum of a project's slots is its
-- count; one slot may go below zero when another backend deleted what it added.
SELECT set_config('app.platform_scope', 'on', true);

CREATE TABLE project_event_counts (
    project_id uuid NOT NULL,
    slot smallint NOT NULL,
    stored bigint DEFAULT 0 NOT NULL,
    CONSTRAINT project_event_counts_pkey PRIMARY KEY (project_id, slot),
    CONSTRAINT project_event_counts_slot_check CHECK (slot >= 0 AND slot < 16)
);

ALTER TABLE project_event_counts ENABLE ROW LEVEL SECURITY;
ALTER TABLE project_event_counts FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON project_event_counts USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE FUNCTION project_event_counts_add() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO project_event_counts AS c (project_id, slot, stored)
    SELECT n.project_id, (pg_backend_pid() % 16)::smallint, count(*)
    FROM added n GROUP BY n.project_id ORDER BY n.project_id
    ON CONFLICT (project_id, slot) DO UPDATE SET stored = c.stored + EXCLUDED.stored;
    RETURN NULL;
END
$$;

CREATE FUNCTION project_event_counts_remove() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO project_event_counts AS c (project_id, slot, stored)
    SELECT o.project_id, (pg_backend_pid() % 16)::smallint, -count(*)
    FROM removed o GROUP BY o.project_id ORDER BY o.project_id
    ON CONFLICT (project_id, slot) DO UPDATE SET stored = c.stored + EXCLUDED.stored;
    RETURN NULL;
END
$$;

CREATE TRIGGER project_event_counts_add AFTER INSERT ON events
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION project_event_counts_add();
CREATE TRIGGER project_event_counts_remove AFTER DELETE ON events
    REFERENCING OLD TABLE AS removed FOR EACH STATEMENT EXECUTE FUNCTION project_event_counts_remove();

INSERT INTO project_event_counts (project_id, slot, stored)
SELECT project_id, 0, count(*) FROM events GROUP BY project_id;
