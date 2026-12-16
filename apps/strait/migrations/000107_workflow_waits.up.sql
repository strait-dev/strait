-- The waits of code-first workflow runs: a sleep, a wait for an event, or a child run that an invoke started.
-- A step that waits has one row here, and a select one row for each of its branches, under the key of its
-- journal row. A wait is open until exactly one of resolved, expired or canceled (specs/workflowwait).
--
-- Workflow waits do not share run_waits: every statement on run_waits was written for job and pipeline waits,
-- which queue the whole run and cancel its other waits when one of them ends. A workflow run keeps its other
-- waits, and its journal row is the result.
CREATE TABLE workflow_run_waits (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid NOT NULL,
    -- The journal row the wait belongs to.
    step_key uuid NOT NULL,
    -- The branch of a select, or empty for a wait of its own.
    label text DEFAULT ''::text NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    kind text NOT NULL,
    state text DEFAULT 'open'::text NOT NULL,
    event_key text,
    filter jsonb,
    -- When a sleep ends, or an event wait times out. Set from the database clock when the wait opens.
    due_at timestamp with time zone,
    -- The run an invoke started, its id fixed when the wait opens.
    child_run_id uuid,
    -- What an invoke starts: kind, slug, version, input and timeout.
    invoke json,
    child_started_at timestamp with time zone,
    matched_event_id uuid,
    opened_at timestamp with time zone DEFAULT now() NOT NULL,
    closed_at timestamp with time zone,
    CONSTRAINT workflow_run_waits_pkey PRIMARY KEY (id),
    CONSTRAINT workflow_run_waits_step_key UNIQUE (run_id, step_key, label),
    CONSTRAINT workflow_run_waits_run_fkey FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE,
    CONSTRAINT workflow_run_waits_kind_check CHECK (kind = ANY (ARRAY['sleep'::text, 'event'::text, 'invoke'::text])),
    CONSTRAINT workflow_run_waits_state_check CHECK (state = ANY (ARRAY['open'::text, 'resolved'::text, 'expired'::text, 'canceled'::text])),
    CONSTRAINT workflow_run_waits_event_check CHECK ((kind = 'event'::text) = (event_key IS NOT NULL)),
    CONSTRAINT workflow_run_waits_child_check CHECK ((kind = 'invoke'::text) = (child_run_id IS NOT NULL)),
    CONSTRAINT workflow_run_waits_closed_check CHECK ((state = 'open'::text) = (closed_at IS NULL))
);

-- A run uses one event once. The lock of the run is the first guard, and this is the second.
CREATE UNIQUE INDEX idx_workflow_run_waits_event_used ON workflow_run_waits (project_id, run_id, matched_event_id)
    WHERE matched_event_id IS NOT NULL;
-- The open event waits an event on a key may end, in the order a delivery walks them.
CREATE INDEX idx_workflow_run_waits_open_key ON workflow_run_waits (project_id, event_key, id)
    WHERE state = 'open' AND kind = 'event';
-- The wait of a child run that ends. A child is in the project of its parent.
CREATE INDEX idx_workflow_run_waits_child ON workflow_run_waits (project_id, child_run_id) WHERE child_run_id IS NOT NULL;

ALTER TABLE workflow_run_waits ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_run_waits FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_run_waits USING (((project_id = rls_project_id()) OR rls_platform()));
