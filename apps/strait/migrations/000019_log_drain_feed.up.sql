-- The log drain reads the finished runs the outbox relay appends here, each drain
-- behind its own durable cursor. Only the fenced relay pass inserts, one pass at
-- a time, so seq is in commit order and a cursor never passes a row it has not
-- seen.

CREATE TABLE log_drain_feed (
    seq bigint GENERATED ALWAYS AS IDENTITY,
    project_id uuid NOT NULL,
    run_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    CONSTRAINT log_drain_feed_pkey PRIMARY KEY (project_id, seq)
);

-- tenant-index: queue-scan
CREATE INDEX idx_log_drain_feed_created ON log_drain_feed USING btree (created_at);

ALTER TABLE log_drain_feed ENABLE ROW LEVEL SECURITY;
ALTER TABLE log_drain_feed FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON log_drain_feed
    USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

-- last_seq is the last feed row the drain is done with. batch_upto fixes the end
-- of the batch being sent, so a repeat carries the same events and the same
-- dedupe token. lease_owner and lease_until keep one node sending for a drain.
CREATE TABLE log_drain_cursors (
    project_id uuid NOT NULL,
    drain_id uuid NOT NULL,
    last_seq bigint DEFAULT 0 NOT NULL,
    batch_upto bigint,
    lease_owner uuid,
    lease_until timestamp with time zone,
    failures integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone,
    last_attempt_at timestamp with time zone,
    CONSTRAINT log_drain_cursors_pkey PRIMARY KEY (project_id, drain_id),
    CONSTRAINT log_drain_cursors_drain_fkey FOREIGN KEY (drain_id) REFERENCES log_drains (id) ON DELETE CASCADE
);

ALTER TABLE log_drain_cursors ENABLE ROW LEVEL SECURITY;
ALTER TABLE log_drain_cursors FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON log_drain_cursors
    USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));
