-- A support grant lets staff of the operator read the debug bundles of one project for a limited time. Its key
-- is of its own kind and lives here, not in api_keys, so no other route or plane can take it for an API key.
CREATE TABLE support_grants (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    -- Null for every environment of the project.
    environment_id uuid,
    name text NOT NULL,
    -- The key itself is shown once and never stored.
    key_hash text NOT NULL,
    key_prefix text NOT NULL,
    -- Whether the reader sees payloads and outputs, and not their hashes. Secrets stay hidden in both cases.
    values_allowed boolean DEFAULT false NOT NULL,
    created_by text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    revoked_at timestamp with time zone,
    CONSTRAINT support_grants_pkey PRIMARY KEY (id),
    CONSTRAINT support_grants_lifetime_check CHECK (expires_at > created_at AND expires_at <= created_at + interval '72 hours'),
    -- A grant goes with its environment. Without one it would open the whole project.
    CONSTRAINT support_grants_environment_fkey FOREIGN KEY (project_id, environment_id)
        REFERENCES environments (project_id, id) ON DELETE CASCADE
);

-- tenant-index: secret-hash
CREATE UNIQUE INDEX idx_support_grants_key_hash ON support_grants (key_hash);
CREATE INDEX idx_support_grants_project_created ON support_grants (project_id, created_at DESC, id DESC);

ALTER TABLE support_grants ENABLE ROW LEVEL SECURITY;
ALTER TABLE support_grants FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON support_grants USING (((project_id = rls_project_id()) OR rls_platform()));
