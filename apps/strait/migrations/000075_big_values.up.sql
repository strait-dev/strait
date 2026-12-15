-- One row for each value kept in object storage, from before its upload until after its object is
-- deleted, so every object can be found from the database without listing the bucket.
--
-- uploading: the row is reserved and the object may not exist yet.
-- stored:    the object exists and nothing refers to it yet.
-- used:      a row of the run refers to it. It stays until its run is deleted.
-- deleting:  nothing refers to it any more. The object goes first, then this row.
--
-- The object key is values/<project_id>/<id>. There is no foreign key to runs or projects: the payload
-- of a run is uploaded before the run exists, and a row outlives its run and its project until a sweep
-- has deleted the object.
CREATE TABLE big_values (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    run_id uuid NOT NULL,
    size_bytes bigint NOT NULL,
    sha256 bytea NOT NULL,
    state text DEFAULT 'uploading' NOT NULL,
    -- When a sweep may take the row. In state deleting it is also the lease of the sweep that has it.
    sweep_after timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT big_values_pkey PRIMARY KEY (id),
    CONSTRAINT big_values_size_bytes_check CHECK (size_bytes > 0),
    CONSTRAINT big_values_sha256_check CHECK (octet_length(sha256) = 32),
    CONSTRAINT big_values_state_check CHECK (state IN ('uploading', 'stored', 'used', 'deleting')),
    CONSTRAINT big_values_sweep_after_check CHECK ((sweep_after IS NULL) = (state = 'used'))
);

CREATE INDEX idx_big_values_project_run ON big_values (project_id, run_id);

-- A value in use is not in this index, so a sweep costs nothing for the values it must leave alone.
-- tenant-index: queue-scan
CREATE INDEX idx_big_values_sweep_after ON big_values (sweep_after) WHERE sweep_after IS NOT NULL;

ALTER TABLE big_values ENABLE ROW LEVEL SECURITY;
ALTER TABLE big_values FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON big_values USING (((project_id = rls_project_id()) OR rls_platform()));
