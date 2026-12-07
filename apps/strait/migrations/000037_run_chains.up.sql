-- One row per run that ended in a state its job chains from, written by the statement that ended
-- it. A consumer starts what the run chains to and deletes the row of the generation it claimed.
-- specs/chaining models this.
CREATE TABLE run_chains (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    -- Tells the chain of one end of the run from the chain of a later one.
    generation bigint DEFAULT 1 NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    due_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT run_chains_pkey PRIMARY KEY (run_id)
);

CREATE INDEX idx_run_chains_project ON run_chains USING btree (project_id);

-- tenant-index: queue-scan
CREATE INDEX idx_run_chains_due ON run_chains USING btree (due_at, run_id);

ALTER TABLE run_chains ENABLE ROW LEVEL SECURITY;
ALTER TABLE run_chains FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON run_chains
    USING (((project_id = rls_project_id()) OR rls_platform()));
