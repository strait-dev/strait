ALTER TABLE job_versions
    ADD COLUMN on_complete_trigger_pipeline text,
    ADD COLUMN on_complete_payload_mapping jsonb,
    ADD COLUMN on_complete_trigger_job text,
    ADD COLUMN on_failure_trigger_job text,
    ADD COLUMN on_failure_trigger_pipeline text,
    ADD COLUMN on_failure_payload_mapping jsonb;

ALTER TABLE jobs
    ADD COLUMN on_complete_trigger_pipeline text,
    ADD COLUMN on_complete_trigger_job text,
    ADD COLUMN on_complete_payload_mapping jsonb,
    ADD COLUMN on_failure_trigger_job text,
    ADD COLUMN on_failure_trigger_pipeline text,
    ADD COLUMN on_failure_payload_mapping jsonb;

CREATE TABLE run_chains (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    -- The grace period is the time the process that ended the run has to start the chain itself.
    next_attempt_at timestamp with time zone DEFAULT (now() + interval '15 seconds') NOT NULL,
    -- A relay holds the row until this time while it starts the chain.
    claimed_until timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    last_error text,
    -- Set when the relay gave up. The row stays for an operator to read.
    failed_at timestamp with time zone,
    CONSTRAINT run_chains_pkey PRIMARY KEY (run_id)
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

CREATE INDEX idx_run_chains_project ON run_chains (project_id, environment_id);

-- tenant-index: queue-scan
CREATE INDEX idx_run_chains_due ON run_chains (next_attempt_at, run_id)
    WHERE failed_at IS NULL;

ALTER TABLE run_chains ENABLE ROW LEVEL SECURITY;
ALTER TABLE run_chains FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON run_chains
    USING (((project_id = rls_project_id()) OR rls_platform()));
