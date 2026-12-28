-- The secret that signs the workflow calls to a customer's own workers. It belongs to the scope of the
-- API key a worker connects with: one environment, or the whole project when environment_id is null.
-- Both secrets are stored encrypted. The one before also signs until previous_expires_at. The purge of
-- a deleted project removes the rows, and the deletion of an environment removes its own.
CREATE TABLE worker_signing_secrets (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    secret text NOT NULL,
    previous_secret text,
    previous_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    -- Null until the first rotation.
    rotated_at timestamp with time zone,
    CONSTRAINT worker_signing_secrets_pkey PRIMARY KEY (id),
    CONSTRAINT worker_signing_secrets_scope_key UNIQUE NULLS NOT DISTINCT (project_id, environment_id),
    CONSTRAINT worker_signing_secrets_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id) ON DELETE CASCADE,
    CONSTRAINT worker_signing_secrets_secret_check CHECK (secret <> ''),
    CONSTRAINT worker_signing_secrets_previous_check CHECK ((previous_secret IS NULL) = (previous_expires_at IS NULL))
);

ALTER TABLE worker_signing_secrets ENABLE ROW LEVEL SECURITY;
ALTER TABLE worker_signing_secrets FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON worker_signing_secrets USING (((project_id = rls_project_id()) OR rls_platform()));
