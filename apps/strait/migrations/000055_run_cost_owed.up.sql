-- A run's cost is owed from the moment its final state commits. The statement that moves the run
-- writes the row, so a process killed after the move and before it writes the cost leaves the
-- debt behind. The transaction that writes the cost to billing_cost_events deletes the row; a
-- sweep records the cost of a row that stays. specs/runcost models this.
CREATE TABLE run_cost_owed (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    -- Selects the worker rate over the HTTP rate.
    worker_mode boolean NOT NULL,
    owed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT run_cost_owed_pkey PRIMARY KEY (run_id),
    CONSTRAINT run_cost_owed_run_id_fkey FOREIGN KEY (run_id) REFERENCES runs(id) ON DELETE CASCADE
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

-- tenant-index: queue-scan
CREATE INDEX idx_run_cost_owed_owed_at ON run_cost_owed (owed_at);

ALTER TABLE run_cost_owed ENABLE ROW LEVEL SECURITY;
ALTER TABLE run_cost_owed FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON run_cost_owed
    USING (((project_id = rls_project_id()) OR rls_platform()));
