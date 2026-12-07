-- Organizations, projects, environments, project settings, secrets, connections, API keys,
-- sign-in codes, and roles.

CREATE FUNCTION bump_cache_version() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
	NEW.cache_version := COALESCE(OLD.cache_version, 0) + 1;
	RETURN NEW;
END;
$$;

CREATE TABLE api_keys (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    key_hash text NOT NULL,
    key_prefix text NOT NULL,
    scopes text[] DEFAULT '{}'::text[] NOT NULL,
    expires_at timestamp with time zone,
    last_used_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    revoked_at timestamp with time zone,
    replaced_by_key_id uuid,
    grace_expires_at timestamp with time zone,
    rate_limit_requests integer,
    rate_limit_window_secs integer,
    environment_id uuid,
    rotation_interval_days integer,
    next_rotation_at timestamp with time zone,
    rotation_webhook_url text,
    org_id text,
    rotation_webhook_secret bytea,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT api_keys_cache_version_nn CHECK ((cache_version IS NOT NULL))
);

CREATE TABLE cli_device_codes (
    id uuid DEFAULT uuidv7() NOT NULL,
    device_code text NOT NULL,
    user_code text NOT NULL,
    -- NULL until someone approves the code into a project.
    project_id uuid,
    api_key_id uuid,
    raw_api_key text,
    status text DEFAULT 'pending'::text NOT NULL,
    scopes text[] DEFAULT '{}'::text[] NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cli_device_codes_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'approved'::text, 'used'::text, 'expired'::text])))
);

-- kms_key_arn names the KMS key that wraps the data keys of this environment's secrets.
-- NULL means the key provider's default key.
CREATE TABLE environments (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    slug text NOT NULL,
    parent_environment_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    is_standard boolean DEFAULT false NOT NULL,
    archived_at timestamp with time zone,
    kms_key_arn text
);

CREATE TABLE known_actors (
    id text NOT NULL,
    email text,
    name text,
    avatar_url text,
    synced_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE project_member_roles (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    user_id text NOT NULL,
    role_id uuid NOT NULL,
    granted_by text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT project_member_roles_cache_version_nn CHECK ((cache_version IS NOT NULL))
);

-- retention_record_forever keeps Record entries with no time limit; retention_record_days is
-- the limit otherwise. preferences holds the settings that are only read as a whole.
CREATE TABLE project_settings (
    project_id uuid NOT NULL,
    max_queued_runs integer,
    max_executing_runs integer,
    max_jobs integer,
    timezone text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    rate_limit_requests integer,
    rate_limit_window_secs integer,
    default_region text,
    max_memory_per_key_bytes integer DEFAULT 1048576,
    max_memory_per_job_bytes integer DEFAULT 10485760,
    max_key_lifetime_days integer DEFAULT 0 NOT NULL,
    audit_export_row_cap bigint DEFAULT 0 NOT NULL,
    retention_runs_days integer DEFAULT 30 NOT NULL,
    -- NULL keeps dead-letter runs as long as every other finished run.
    retention_dead_letter_days integer,
    retention_events_days integer DEFAULT 30 NOT NULL,
    retention_record_days integer DEFAULT 365 NOT NULL,
    retention_record_forever boolean DEFAULT false NOT NULL,
    min_schedule_interval_secs integer DEFAULT 60 NOT NULL,
    preferences jsonb DEFAULT '{}'::jsonb NOT NULL,
    max_child_runs integer DEFAULT 1000 NOT NULL,
    max_lineage_depth integer DEFAULT 10 NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    max_reported_cost_per_run_microusd bigint DEFAULT 10000000000 NOT NULL,
    CONSTRAINT project_settings_max_child_runs_check CHECK ((max_child_runs BETWEEN 1 AND 10000)),
    CONSTRAINT project_settings_max_lineage_depth_check CHECK ((max_lineage_depth BETWEEN 1 AND 50)),
    CONSTRAINT project_settings_cache_version_nn CHECK ((cache_version IS NOT NULL)),
    CONSTRAINT project_settings_retention_runs_days_check CHECK ((retention_runs_days >= 1)),
    CONSTRAINT project_settings_retention_dead_letter_days_check CHECK ((retention_dead_letter_days >= 1)),
    CONSTRAINT project_settings_retention_events_days_check CHECK ((retention_events_days BETWEEN 7 AND 30)),
    CONSTRAINT project_settings_retention_record_days_check CHECK ((retention_record_days >= 365)),
    CONSTRAINT project_settings_min_schedule_interval_check CHECK ((min_schedule_interval_secs >= 60)),
    CONSTRAINT project_settings_max_reported_cost_check CHECK ((max_reported_cost_per_run_microusd >= 1 AND max_reported_cost_per_run_microusd <= 1000000000000))
);

CREATE TABLE project_rate_limits (
    project_id uuid NOT NULL,
    tokens integer DEFAULT 1000 NOT NULL,
    max_tokens integer DEFAULT 1000 NOT NULL,
    refill_per_sec integer DEFAULT 100 NOT NULL,
    last_refill_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE project_roles (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    description text,
    permissions text[] DEFAULT '{}'::text[] NOT NULL,
    is_system boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    parent_role_id uuid,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT project_roles_cache_version_nn CHECK ((cache_version IS NOT NULL))
);

-- org_id is organizations.id. Callers name an organization by its external reference.
-- purge_started_at is set by the first purge batch of a deleted project, after which the
-- project cannot be revived.
CREATE TABLE projects (
    id uuid DEFAULT uuidv7() NOT NULL,
    org_id uuid,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    name text DEFAULT ''::text NOT NULL,
    slug text,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    suspended_at timestamp with time zone,
    purge_started_at timestamp with time zone,
    CONSTRAINT projects_id_not_nil CHECK ((id <> '00000000-0000-0000-0000-000000000000'::uuid))
);

-- external_ref is the organization id of the sign-in system, which is the id the API takes.
-- timezone is where the day and month of an organization cost budget begin.
CREATE TABLE organizations (
    id uuid DEFAULT uuidv7() NOT NULL,
    external_ref text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    timezone text DEFAULT 'UTC'::text NOT NULL,
    CONSTRAINT organizations_external_ref_check CHECK ((external_ref <> ''::text)),
    CONSTRAINT organizations_timezone_check CHECK ((timezone <> ''::text))
);

CREATE TABLE org_members (
    org_id uuid NOT NULL,
    user_id text NOT NULL,
    role text DEFAULT 'member'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT org_members_role_check CHECK ((role = ANY (ARRAY['owner'::text, 'admin'::text, 'member'::text]))),
    CONSTRAINT org_members_user_id_check CHECK ((user_id <> ''::text))
);

-- Users an organization removed. A claim mapping never admits one of them: removing a person
-- must not turn their sign-in token into a machine's.
CREATE TABLE org_former_members (
    org_id uuid NOT NULL,
    user_id text NOT NULL,
    removed_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT org_former_members_user_id_check CHECK ((user_id <> ''::text))
);

-- Sessions the sign-in service ended. A row outlives every token issued for its session.
CREATE TABLE revoked_sessions (
    session_id text NOT NULL,
    revoked_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    CONSTRAINT revoked_sessions_pkey PRIMARY KEY (session_id),
    CONSTRAINT revoked_sessions_session_id_check CHECK ((session_id <> ''::text))
);

CREATE INDEX idx_revoked_sessions_expires_at ON revoked_sessions USING btree (expires_at);

-- Which machine tokens of the trusted issuer reach a project. A token matches a row when the
-- named claim holds the value; it gets the role's permissions, narrowed by scopes when set.
CREATE TABLE oidc_claim_mappings (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    claim_name text NOT NULL,
    claim_value text NOT NULL,
    role_id uuid NOT NULL,
    scopes text[] DEFAULT '{}'::text[] NOT NULL,
    created_by text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT oidc_claim_mappings_pkey PRIMARY KEY (id),
    CONSTRAINT oidc_claim_mappings_claim_key UNIQUE (project_id, claim_name, claim_value),
    CONSTRAINT oidc_claim_mappings_claim_check CHECK (((claim_name <> ''::text) AND (claim_value <> ''::text)))
);

-- The organization a caller names, and the name of an organization a row points at.
CREATE FUNCTION org_id_of(ref text) RETURNS uuid
    LANGUAGE sql STABLE
    AS $$ SELECT o.id FROM organizations o WHERE o.external_ref = ref $$;

CREATE FUNCTION org_ref_of(org uuid) RETURNS text
    LANGUAGE sql STABLE
    AS $$ SELECT o.external_ref FROM organizations o WHERE o.id = org $$;

-- A secret value is one sealed envelope. An environment secret is also an environment variable.
-- job_id mirrors scope_id for job secrets, so that deleting the job deletes them.
CREATE TABLE secrets (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    scope_kind text NOT NULL,
    scope_id uuid,
    name text NOT NULL,
    value_sealed bytea NOT NULL,
    key_version text NOT NULL,
    rotated_at timestamp with time zone,
    created_by text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    job_id uuid GENERATED ALWAYS AS (CASE WHEN scope_kind = 'job'::text THEN scope_id END) STORED,
    CONSTRAINT secrets_scope_kind_check CHECK ((scope_kind = ANY (ARRAY['environment'::text, 'job'::text, 'tool'::text, 'workflow'::text]))),
    CONSTRAINT secrets_scope_id_check CHECK (((scope_kind = 'environment'::text) = (scope_id IS NULL)))
);

-- A signed-in account of an outside app. Revoking drops the tokens and keeps the row.
CREATE TABLE connections (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid NOT NULL,
    provider text NOT NULL,
    label text DEFAULT ''::text NOT NULL,
    external_account_id text NOT NULL,
    scopes text[] DEFAULT '{}'::text[] NOT NULL,
    tokens_sealed bytea,
    key_version text,
    state text DEFAULT 'active'::text NOT NULL,
    expires_at timestamp with time zone,
    revoked_at timestamp with time zone,
    created_by text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT connections_state_check CHECK ((state = ANY (ARRAY['active'::text, 'expired'::text, 'revoked'::text]))),
    CONSTRAINT connections_revoked_check CHECK ((((state = 'revoked'::text) = (tokens_sealed IS NULL)) AND ((state = 'revoked'::text) = (revoked_at IS NOT NULL))))
);

CREATE TABLE resource_policies (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    resource_type text NOT NULL,
    resource_id text NOT NULL,
    user_id text NOT NULL,
    actions text[] DEFAULT '{}'::text[] NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT resource_policies_cache_version_nn CHECK ((cache_version IS NOT NULL))
);

CREATE TABLE tag_policies (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    resource_type text NOT NULL,
    user_id text NOT NULL,
    tag_key text NOT NULL,
    tag_value text,
    actions text[] DEFAULT '{}'::text[] NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT tag_policies_cache_version_nn CHECK ((cache_version IS NOT NULL))
);

ALTER TABLE ONLY api_keys
    ADD CONSTRAINT api_keys_pkey PRIMARY KEY (id);

ALTER TABLE ONLY cli_device_codes
    ADD CONSTRAINT cli_device_codes_device_code_key UNIQUE (device_code);

ALTER TABLE ONLY cli_device_codes
    ADD CONSTRAINT cli_device_codes_pkey PRIMARY KEY (id);

ALTER TABLE ONLY cli_device_codes
    ADD CONSTRAINT cli_device_codes_user_code_key UNIQUE (user_code);

ALTER TABLE ONLY environments
    ADD CONSTRAINT environments_pkey PRIMARY KEY (id);

ALTER TABLE ONLY environments
    ADD CONSTRAINT environments_project_id_slug_key UNIQUE (project_id, slug);

-- The target of the references that keep an environment inside its project.
ALTER TABLE ONLY environments
    ADD CONSTRAINT environments_project_id_id_key UNIQUE (project_id, id);

ALTER TABLE ONLY known_actors
    ADD CONSTRAINT known_actors_pkey PRIMARY KEY (id);

ALTER TABLE ONLY project_member_roles
    ADD CONSTRAINT project_member_roles_pkey PRIMARY KEY (id);

ALTER TABLE ONLY project_member_roles
    ADD CONSTRAINT project_member_roles_project_id_user_id_key UNIQUE (project_id, user_id);

ALTER TABLE ONLY project_settings
    ADD CONSTRAINT project_settings_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY project_rate_limits
    ADD CONSTRAINT project_rate_limits_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY project_roles
    ADD CONSTRAINT project_roles_pkey PRIMARY KEY (id);

ALTER TABLE ONLY project_roles
    ADD CONSTRAINT project_roles_project_id_name_key UNIQUE (project_id, name);

ALTER TABLE ONLY projects
    ADD CONSTRAINT projects_pkey PRIMARY KEY (id);

ALTER TABLE ONLY organizations
    ADD CONSTRAINT organizations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY organizations
    ADD CONSTRAINT organizations_external_ref_key UNIQUE (external_ref);

ALTER TABLE ONLY org_members
    ADD CONSTRAINT org_members_pkey PRIMARY KEY (org_id, user_id);

ALTER TABLE ONLY org_former_members
    ADD CONSTRAINT org_former_members_pkey PRIMARY KEY (org_id, user_id);

ALTER TABLE ONLY secrets
    ADD CONSTRAINT secrets_pkey PRIMARY KEY (id);

ALTER TABLE ONLY secrets
    ADD CONSTRAINT secrets_scope_name_key UNIQUE NULLS NOT DISTINCT (project_id, environment_id, scope_kind, scope_id, name);

ALTER TABLE ONLY connections
    ADD CONSTRAINT connections_pkey PRIMARY KEY (id);

ALTER TABLE ONLY connections
    ADD CONSTRAINT connections_account_key UNIQUE (project_id, environment_id, provider, external_account_id);

ALTER TABLE ONLY resource_policies
    ADD CONSTRAINT resource_policies_pkey PRIMARY KEY (id);

ALTER TABLE ONLY resource_policies
    ADD CONSTRAINT resource_policies_project_resource_user_key UNIQUE (project_id, resource_type, resource_id, user_id);

ALTER TABLE ONLY tag_policies
    ADD CONSTRAINT tag_policies_pkey PRIMARY KEY (id);

ALTER TABLE ONLY tag_policies
    ADD CONSTRAINT tag_policies_project_id_resource_type_user_id_tag_key_tag_v_key UNIQUE (project_id, resource_type, user_id, tag_key, tag_value);

CREATE INDEX idx_api_keys_grace_expires_at ON api_keys USING btree (grace_expires_at);

CREATE UNIQUE INDEX idx_api_keys_key_hash ON api_keys USING btree (key_hash);

CREATE INDEX idx_api_keys_org_active_created ON api_keys USING btree (org_id, created_at DESC) WHERE ((org_id IS NOT NULL) AND (revoked_at IS NULL));

CREATE INDEX idx_api_keys_org_id ON api_keys USING btree (org_id) WHERE (org_id IS NOT NULL);

CREATE INDEX idx_api_keys_project_active_created ON api_keys USING btree (project_id, created_at DESC) WHERE (revoked_at IS NULL);

CREATE INDEX idx_api_keys_project_id ON api_keys USING btree (project_id);

CREATE INDEX idx_cli_device_codes_device_code ON cli_device_codes USING btree (device_code);

CREATE INDEX idx_cli_device_codes_expires_at ON cli_device_codes USING btree (expires_at);

CREATE INDEX idx_environments_parent_id ON environments USING btree (parent_environment_id) WHERE (parent_environment_id IS NOT NULL);

CREATE INDEX idx_member_roles_project ON project_member_roles USING btree (project_id);

CREATE INDEX idx_member_roles_user ON project_member_roles USING btree (user_id);

CREATE INDEX idx_project_rate_limits_updated_at_desc ON project_rate_limits USING btree (updated_at DESC NULLS LAST);

CREATE INDEX idx_project_roles_parent_role_id ON project_roles USING btree (parent_role_id);

CREATE INDEX idx_project_roles_project ON project_roles USING btree (project_id);

CREATE INDEX idx_projects_org_id ON projects USING btree (org_id);

CREATE INDEX idx_projects_org_id_active ON projects USING btree (org_id) WHERE (deleted_at IS NULL);

-- A soft-deleted project does not hold its slug: it is revived by a create with that slug, or
-- replaced once it can no longer be revived.
CREATE UNIQUE INDEX idx_projects_org_slug_live ON projects USING btree (org_id, slug) WHERE (deleted_at IS NULL);

CREATE INDEX idx_org_members_user ON org_members USING btree (user_id);

-- tenant-index: foreign key cascade from jobs
CREATE INDEX idx_secrets_job_id ON secrets USING btree (job_id) WHERE (job_id IS NOT NULL);

-- tenant-index: foreign key cascade from environments
CREATE INDEX idx_secrets_environment_id ON secrets USING btree (environment_id) WHERE (environment_id IS NOT NULL);

-- tenant-index: foreign key cascade from environments
CREATE INDEX idx_connections_environment_id ON connections USING btree (environment_id);

-- tenant-index: purge scan across projects
CREATE INDEX idx_connections_revoked ON connections USING btree (revoked_at) WHERE (state = 'revoked'::text);

CREATE INDEX idx_resource_policies_resource ON resource_policies USING btree (resource_type, resource_id);

CREATE INDEX idx_resource_policies_user ON resource_policies USING btree (user_id);

CREATE INDEX idx_tag_policies_lookup ON tag_policies USING btree (project_id, resource_type, user_id);

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON api_keys FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON project_member_roles FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON project_settings FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON project_roles FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON resource_policies FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON tag_policies FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

ALTER TABLE ONLY environments
    ADD CONSTRAINT environments_parent_environment_id_fkey FOREIGN KEY (project_id, parent_environment_id) REFERENCES environments(project_id, id);

ALTER TABLE ONLY org_members
    ADD CONSTRAINT org_members_org_id_fkey FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE;

ALTER TABLE ONLY org_former_members
    ADD CONSTRAINT org_former_members_org_id_fkey FOREIGN KEY (org_id) REFERENCES organizations(id) ON DELETE CASCADE;

ALTER TABLE ONLY secrets
    ADD CONSTRAINT secrets_environment_id_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id) ON DELETE CASCADE;

ALTER TABLE ONLY connections
    ADD CONSTRAINT connections_environment_id_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id) ON DELETE CASCADE;

ALTER TABLE ONLY project_member_roles
    ADD CONSTRAINT project_member_roles_role_id_fkey FOREIGN KEY (role_id) REFERENCES project_roles(id) ON DELETE CASCADE;

ALTER TABLE ONLY project_roles
    ADD CONSTRAINT project_roles_parent_role_id_fkey FOREIGN KEY (parent_role_id) REFERENCES project_roles(id) ON DELETE SET NULL;

CREATE INDEX idx_oidc_claim_mappings_role_id ON oidc_claim_mappings USING btree (role_id);

ALTER TABLE ONLY oidc_claim_mappings
    ADD CONSTRAINT oidc_claim_mappings_role_id_fkey FOREIGN KEY (role_id) REFERENCES project_roles(id) ON DELETE CASCADE;

COMMENT ON COLUMN api_keys.rotation_webhook_secret IS 'HMAC signing secret for rotation_webhook_url notifications. Encrypted at rest via crypto.Encryptor.';
