-- Projects, environments, API keys, sign-in codes, roles, and project settings.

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
    project_id uuid NOT NULL,
    api_key_id uuid,
    raw_api_key text,
    status text DEFAULT 'pending'::text NOT NULL,
    scopes text[] DEFAULT '{}'::text[] NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cli_device_codes_status_check CHECK ((status = ANY (ARRAY['pending'::text, 'approved'::text, 'used'::text, 'expired'::text])))
);

CREATE TABLE environments (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    slug text NOT NULL,
    parent_id uuid,
    variables jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    variables_encrypted bytea,
    is_standard boolean DEFAULT false NOT NULL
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

CREATE TABLE project_quotas (
    project_id uuid NOT NULL,
    max_queued_runs integer,
    max_executing_runs integer,
    max_jobs integer,
    timezone text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    max_cost_per_run_microusd bigint,
    max_daily_cost_microusd bigint,
    rate_limit_requests integer,
    rate_limit_window_secs integer,
    default_region text,
    max_memory_per_key_bytes integer DEFAULT 1048576,
    max_memory_per_job_bytes integer DEFAULT 10485760,
    monthly_budget_microusd bigint DEFAULT '-1'::integer,
    budget_action text DEFAULT 'notify'::text,
    max_key_lifetime_days integer DEFAULT 0 NOT NULL,
    audit_retention_days integer DEFAULT 0 NOT NULL,
    audit_export_row_cap bigint DEFAULT 0 NOT NULL,
    audit_retention_override_set boolean DEFAULT false,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT project_quotas_cache_version_nn CHECK ((cache_version IS NOT NULL))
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

CREATE TABLE projects (
    id uuid DEFAULT uuidv7() NOT NULL,
    org_id text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    name text DEFAULT ''::text NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    deleted_at timestamp with time zone,
    suspended boolean DEFAULT false NOT NULL,
    CONSTRAINT projects_id_not_nil CHECK ((id <> '00000000-0000-0000-0000-000000000000'::uuid))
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

ALTER TABLE ONLY known_actors
    ADD CONSTRAINT known_actors_pkey PRIMARY KEY (id);

ALTER TABLE ONLY project_member_roles
    ADD CONSTRAINT project_member_roles_pkey PRIMARY KEY (id);

ALTER TABLE ONLY project_member_roles
    ADD CONSTRAINT project_member_roles_project_id_user_id_key UNIQUE (project_id, user_id);

ALTER TABLE ONLY project_quotas
    ADD CONSTRAINT project_quotas_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY project_rate_limits
    ADD CONSTRAINT project_rate_limits_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY project_roles
    ADD CONSTRAINT project_roles_pkey PRIMARY KEY (id);

ALTER TABLE ONLY project_roles
    ADD CONSTRAINT project_roles_project_id_name_key UNIQUE (project_id, name);

ALTER TABLE ONLY projects
    ADD CONSTRAINT projects_pkey PRIMARY KEY (id);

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

CREATE INDEX idx_environments_parent_id ON environments USING btree (parent_id) WHERE (parent_id IS NOT NULL);

CREATE INDEX idx_member_roles_project ON project_member_roles USING btree (project_id);

CREATE INDEX idx_member_roles_user ON project_member_roles USING btree (user_id);

CREATE INDEX idx_project_rate_limits_updated_at_desc ON project_rate_limits USING btree (updated_at DESC NULLS LAST);

CREATE INDEX idx_project_roles_parent_role_id ON project_roles USING btree (parent_role_id);

CREATE INDEX idx_project_roles_project ON project_roles USING btree (project_id);

CREATE INDEX idx_projects_org_id ON projects USING btree (org_id);

CREATE INDEX idx_projects_org_id_active ON projects USING btree (org_id) WHERE (deleted_at IS NULL);

CREATE INDEX idx_resource_policies_resource ON resource_policies USING btree (resource_type, resource_id);

CREATE INDEX idx_resource_policies_user ON resource_policies USING btree (user_id);

CREATE INDEX idx_tag_policies_lookup ON tag_policies USING btree (project_id, resource_type, user_id);

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON api_keys FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON project_member_roles FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON project_quotas FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON project_roles FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON resource_policies FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON tag_policies FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

ALTER TABLE ONLY environments
    ADD CONSTRAINT environments_parent_id_fkey FOREIGN KEY (parent_id) REFERENCES environments(id);

ALTER TABLE ONLY project_member_roles
    ADD CONSTRAINT project_member_roles_role_id_fkey FOREIGN KEY (role_id) REFERENCES project_roles(id) ON DELETE CASCADE;

ALTER TABLE ONLY project_roles
    ADD CONSTRAINT project_roles_parent_role_id_fkey FOREIGN KEY (parent_role_id) REFERENCES project_roles(id) ON DELETE SET NULL;

COMMENT ON COLUMN api_keys.rotation_webhook_secret IS 'HMAC signing secret for rotation_webhook_url notifications. Encrypted at rest via crypto.Encryptor.';
