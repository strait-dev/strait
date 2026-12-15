-- Events a wait of a workflow run may still use. A wait takes the oldest event of its key that came after
-- its run was created, so an event stays while a run of its project that is older than it is open.
CREATE TABLE workflow_events (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    event_key text NOT NULL,
    payload json,
    payload_ref json,
    received_at timestamp with time zone DEFAULT clock_timestamp() NOT NULL,
    -- Null until the waits that were open when the event came have been looked at.
    waits_checked_at timestamp with time zone,
    CONSTRAINT workflow_events_pkey PRIMARY KEY (id),
    CONSTRAINT workflow_events_event_key_check CHECK (char_length(event_key) BETWEEN 1 AND 512),
    CONSTRAINT workflow_events_payload_check CHECK (num_nonnulls(payload, payload_ref) <= 1)
);

CREATE INDEX idx_workflow_events_key ON workflow_events (project_id, environment_id, event_key, received_at, id);
CREATE INDEX idx_workflow_events_received ON workflow_events (project_id, received_at);
-- tenant-index: queue-scan
CREATE INDEX idx_workflow_events_unchecked ON workflow_events (received_at) WHERE waits_checked_at IS NULL;

-- How many events a project has stored, as of the last sweep. A project at its limit has full_since set, and
-- gets no new event until the sweep has made room.
CREATE TABLE workflow_event_totals (
    project_id uuid NOT NULL,
    events bigint NOT NULL,
    full_since timestamp with time zone,
    counted_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflow_event_totals_pkey PRIMARY KEY (project_id)
);

ALTER TABLE workflow_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_events FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_events USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE workflow_event_totals ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_event_totals FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_event_totals USING (((project_id = rls_project_id()) OR rls_platform()));
