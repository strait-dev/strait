-- The webhook secret of a project signs the deliveries of no subscription: job webhooks and the
-- announcements of event waits. Both secrets are stored encrypted. The one before is also valid
-- for signing until previous_expires_at. The purge of a deleted project removes the row.
CREATE TABLE project_webhook_secrets (
    project_id uuid NOT NULL,
    secret text NOT NULL,
    previous_secret text,
    previous_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    -- Null until the first rotation.
    rotated_at timestamp with time zone,
    CONSTRAINT project_webhook_secrets_pkey PRIMARY KEY (project_id),
    CONSTRAINT project_webhook_secrets_secret_check CHECK (secret <> ''),
    CONSTRAINT project_webhook_secrets_previous_check CHECK ((previous_secret IS NULL) = (previous_expires_at IS NULL))
);

ALTER TABLE project_webhook_secrets ENABLE ROW LEVEL SECURITY;
ALTER TABLE project_webhook_secrets FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON project_webhook_secrets USING (((project_id = rls_project_id()) OR rls_platform()));
