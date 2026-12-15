-- A value in object storage can have several owners: the run that gave it as its result and a replay
-- that takes it as its input, or an event and the steps that took it. Each owner has one row here, and
-- only the delete of the last one lets the object go.
--
-- There is no foreign key to the owner: a run is a big table, and the statement that deletes an owner
-- deletes its rows here.
CREATE TABLE big_value_refs (
    project_id uuid NOT NULL,
    owner_kind text NOT NULL,
    owner_id uuid NOT NULL,
    value_id uuid NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT big_value_refs_pkey PRIMARY KEY (project_id, owner_kind, owner_id, value_id),
    CONSTRAINT big_value_refs_owner_kind_check CHECK (owner_kind IN ('event', 'step', 'run')),
    -- A row of big_values cannot go while an owner refers to it.
    CONSTRAINT big_value_refs_value_id_fkey FOREIGN KEY (value_id) REFERENCES big_values (id)
);

CREATE INDEX idx_big_value_refs_project_value ON big_value_refs (project_id, value_id);

ALTER TABLE big_value_refs ENABLE ROW LEVEL SECURITY;
ALTER TABLE big_value_refs FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON big_value_refs USING (((project_id = rls_project_id()) OR rls_platform()));

-- upload_ends_at is when object storage can take no upload of the value any more. No object is deleted
-- before it, so bytes that arrive late never come back after the delete. run_id is the run that uploaded
-- the value. In state stored with a sweep_after that has come, a sweep looks for owners: it deletes a
-- value without one, and sets a value with one back to used.
ALTER TABLE big_values
    ADD COLUMN upload_ends_at timestamp with time zone DEFAULT now() + interval '20 minutes' NOT NULL;

-- The input or the result of a run that is kept in object storage: its key, size and hash. The column of
-- the value itself is then NULL.
ALTER TABLE runs
    ADD COLUMN payload_ref jsonb,
    ADD COLUMN result_ref jsonb;

ALTER TABLE runs ADD CONSTRAINT runs_one_payload_check CHECK (payload IS NULL OR payload_ref IS NULL) NOT VALID;
ALTER TABLE runs ADD CONSTRAINT runs_one_result_check CHECK (result IS NULL OR result_ref IS NULL) NOT VALID;
