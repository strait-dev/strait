-- What a sink of the event relay did not get: one row for each published event and each sink that refused its rows
-- or could not be reached. It commits with the event's publication mark and goes in the transaction that writes the
-- rows, so an event is either in the sink, owed to it, or given up on (failed_at). It holds ids only: the rows are
-- built again from the event.
CREATE TABLE event_sink_owed (
    event_id uuid NOT NULL,
    sink text NOT NULL,
    project_id uuid NOT NULL,
    aggregate_type text NOT NULL,
    aggregate_id text NOT NULL,
    seq bigint NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone NOT NULL,
    tried_at timestamp with time zone,
    last_error text,
    failed_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT event_sink_owed_pkey PRIMARY KEY (event_id, sink)
);

-- tenant-index: queue-scan
CREATE INDEX idx_event_sink_owed_due ON event_sink_owed (sink, next_attempt_at, seq) WHERE failed_at IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_event_sink_owed_oldest ON event_sink_owed (sink, seq) WHERE failed_at IS NULL;

CREATE INDEX idx_event_sink_owed_aggregate ON event_sink_owed (project_id, aggregate_type, aggregate_id, sink, seq)
    WHERE failed_at IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_event_sink_owed_failed ON event_sink_owed (failed_at) WHERE failed_at IS NOT NULL;

ALTER TABLE event_sink_owed ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_sink_owed FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON event_sink_owed
    USING (((project_id = rls_project_id()) OR rls_platform()));
