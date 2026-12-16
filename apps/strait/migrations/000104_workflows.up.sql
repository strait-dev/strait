-- Code-first workflows: the workflows of a project, their code versions, and the endpoints that run them.
--
-- A workflow is made by a registration, never by a person. It points at the code version new runs start on.
CREATE TABLE workflows (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    slug text NOT NULL,
    -- New runs start on this version. Null only while the project is purged.
    current_version_id uuid,
    enabled boolean DEFAULT true NOT NULL,
    -- What a run does when its endpoint answers that the code of its version is gone.
    version_gone_policy text DEFAULT 'move_on'::text NOT NULL,
    max_concurrency integer,
    max_concurrency_per_key integer,
    archived_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflows_pkey PRIMARY KEY (id),
    CONSTRAINT workflows_slug_key UNIQUE NULLS NOT DISTINCT (project_id, environment_id, slug),
    CONSTRAINT workflows_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id),
    CONSTRAINT workflows_slug_check CHECK (char_length(slug) BETWEEN 1 AND 255),
    CONSTRAINT workflows_version_gone_policy_check CHECK (version_gone_policy = ANY (ARRAY['move_on'::text, 'hold'::text])),
    CONSTRAINT workflows_max_concurrency_check CHECK (max_concurrency > 0),
    CONSTRAINT workflows_max_concurrency_per_key_check CHECK (max_concurrency_per_key > 0)
);

-- One address that runs workflows, with the secret that signs the calls to it. After a rotation the
-- previous secret signs too until its time is over. The secrets are encrypted under a key that is
-- derived for this column and this project.
CREATE TABLE workflow_endpoints (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    url text NOT NULL,
    signing_secret text NOT NULL,
    previous_signing_secret text,
    previous_secret_expires_at timestamp with time zone,
    rotated_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflow_endpoints_pkey PRIMARY KEY (id),
    -- A version names an endpoint of its own project.
    CONSTRAINT workflow_endpoints_project_id_id_key UNIQUE (project_id, id),
    CONSTRAINT workflow_endpoints_url_key UNIQUE NULLS NOT DISTINCT (project_id, environment_id, url),
    CONSTRAINT workflow_endpoints_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id),
    -- A longer text does not fit the unique index.
    CONSTRAINT workflow_endpoints_url_check CHECK (octet_length(url) BETWEEN 1 AND 2048),
    CONSTRAINT workflow_endpoints_previous_check CHECK ((previous_signing_secret IS NULL) = (previous_secret_expires_at IS NULL))
);

-- One build of one workflow. The definition never changes: the trigger below holds that. Where the
-- version runs may change, and the last registration wins.
CREATE TABLE workflow_versions (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    workflow_id uuid NOT NULL,
    code_version text NOT NULL,
    definition_hash bytea NOT NULL,
    name text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    input_schema json,
    retry json,
    -- From retry: how many calls in a row may fail and save nothing.
    max_attempts integer NOT NULL,
    -- Null means the default of the server.
    budget_ms bigint,
    timeout_ms bigint,
    run_timeout_ms bigint,
    dispatch_mode text NOT NULL,
    -- Set for http and null for worker.
    endpoint_id uuid,
    queue_name text NOT NULL,
    protocol_version text NOT NULL,
    sdk_name text,
    sdk_version text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    -- When the place the version runs last changed.
    target_changed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT workflow_versions_pkey PRIMARY KEY (id),
    CONSTRAINT workflow_versions_code_version_key UNIQUE (workflow_id, code_version),
    -- The current version of a workflow is one of its own.
    CONSTRAINT workflow_versions_workflow_id_id_key UNIQUE (workflow_id, id),
    CONSTRAINT workflow_versions_workflow_fkey FOREIGN KEY (workflow_id) REFERENCES workflows(id),
    CONSTRAINT workflow_versions_endpoint_fkey FOREIGN KEY (project_id, endpoint_id) REFERENCES workflow_endpoints(project_id, id),
    CONSTRAINT workflow_versions_code_version_check CHECK (char_length(code_version) BETWEEN 1 AND 128),
    CONSTRAINT workflow_versions_definition_hash_check CHECK (octet_length(definition_hash) = 32),
    CONSTRAINT workflow_versions_max_attempts_check CHECK (max_attempts > 0),
    CONSTRAINT workflow_versions_dispatch_mode_check CHECK (dispatch_mode = ANY (ARRAY['http'::text, 'worker'::text])),
    CONSTRAINT workflow_versions_endpoint_check CHECK ((dispatch_mode = 'http'::text) = (endpoint_id IS NOT NULL))
);

ALTER TABLE workflows
    ADD CONSTRAINT workflows_current_version_fkey FOREIGN KEY (id, current_version_id)
    REFERENCES workflow_versions(workflow_id, id) ON DELETE SET NULL (current_version_id);

-- Postgres looks up the versions of an endpoint when one is deleted.
CREATE INDEX idx_workflow_versions_endpoint ON workflow_versions (project_id, endpoint_id) WHERE endpoint_id IS NOT NULL;

CREATE FUNCTION workflow_versions_keep_definition() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    RAISE EXCEPTION 'code version % of workflow % has a definition, and it cannot change', OLD.code_version, OLD.workflow_id
        USING ERRCODE = 'integrity_constraint_violation';
END;
$$;

CREATE TRIGGER workflow_versions_keep_definition BEFORE UPDATE ON workflow_versions
    FOR EACH ROW WHEN ((
        OLD.id, OLD.project_id, OLD.environment_id, OLD.workflow_id, OLD.code_version, OLD.definition_hash, OLD.name, OLD.description,
        OLD.input_schema::text, OLD.retry::text, OLD.max_attempts, OLD.budget_ms, OLD.timeout_ms, OLD.run_timeout_ms, OLD.created_at
    ) IS DISTINCT FROM (
        NEW.id, NEW.project_id, NEW.environment_id, NEW.workflow_id, NEW.code_version, NEW.definition_hash, NEW.name, NEW.description,
        NEW.input_schema::text, NEW.retry::text, NEW.max_attempts, NEW.budget_ms, NEW.timeout_ms, NEW.run_timeout_ms, NEW.created_at
    ))
    EXECUTE FUNCTION workflow_versions_keep_definition();

ALTER TABLE workflows ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflows FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflows USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE workflow_endpoints ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_endpoints FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_endpoints USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE workflow_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_versions FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_versions USING (((project_id = rls_project_id()) OR rls_platform()));

-- A trigger with an idempotency key may name a workflow.
ALTER TABLE trigger_keys DROP CONSTRAINT trigger_keys_scope_kind_check;
ALTER TABLE trigger_keys ADD CONSTRAINT trigger_keys_scope_kind_check
    CHECK (scope_kind IN ('job', 'pipeline', 'workflow')) NOT VALID;
