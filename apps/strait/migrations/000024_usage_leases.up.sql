-- Allowances nodes lease from a project's usage meters. The committed usage of a meter is
-- usage_daily plus what the stripes here have not flushed. granted is what the node may
-- still count against the limit; it is NULL for a meter with no limit, which only counts.
CREATE TABLE usage_leases (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    meter text NOT NULL,
    day date NOT NULL,
    granted bigint,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT usage_leases_pkey PRIMARY KEY (id),
    CONSTRAINT usage_leases_granted_check CHECK (granted >= 0)
) WITH (fillfactor = 50);

CREATE INDEX idx_usage_leases_project ON usage_leases USING btree (project_id, meter, day);

ALTER TABLE usage_leases ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_leases FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON usage_leases USING (((project_id = rls_project_id()) OR rls_platform()));

-- A lease counts into several rows, so concurrent transactions spending one lease do not
-- wait for each other's row lock.
CREATE TABLE usage_lease_stripes (
    lease_id uuid NOT NULL,
    stripe smallint NOT NULL,
    consumed bigint DEFAULT 0 NOT NULL,
    CONSTRAINT usage_lease_stripes_pkey PRIMARY KEY (lease_id, stripe),
    CONSTRAINT usage_lease_stripes_consumed_check CHECK (consumed >= 0),
    CONSTRAINT usage_lease_stripes_lease_id_fkey FOREIGN KEY (lease_id) REFERENCES usage_leases(id) ON DELETE CASCADE
) WITH (fillfactor = 50);
