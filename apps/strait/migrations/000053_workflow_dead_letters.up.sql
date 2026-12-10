-- A timer whose firing failed on every allowed attempt waits here until it is replayed, so one
-- event that cannot be applied stops nothing else.
CREATE TABLE workflow_dead_letters (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    -- The kind and subject of the timer, as in timers.
    kind text NOT NULL,
    subject_id text NOT NULL,
    -- The pipeline run the timer would have moved. A run timeout of a run outside a pipeline has none.
    workflow_run_id uuid,
    attempts integer NOT NULL,
    last_error text NOT NULL,
    dead_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflow_dead_letters_pkey PRIMARY KEY (id),
    CONSTRAINT workflow_dead_letters_subject_key UNIQUE (kind, subject_id)
);

CREATE INDEX idx_workflow_dead_letters_project ON workflow_dead_letters (project_id, dead_at DESC, id DESC);

ALTER TABLE workflow_dead_letters ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_dead_letters FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_dead_letters USING (((project_id = rls_project_id()) OR rls_platform()));
