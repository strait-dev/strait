-- Jobs, their versions, groups, secrets, memory, canaries, and endpoint circuits.

CREATE TABLE canary_deployments (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_id uuid,
    job_id uuid,
    project_id uuid NOT NULL,
    environment_id uuid,
    source_version integer NOT NULL,
    target_version integer NOT NULL,
    traffic_pct integer DEFAULT 0 NOT NULL,
    status text DEFAULT 'active'::text NOT NULL,
    auto_promote_config jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT canary_deployments_traffic_pct_check CHECK (((traffic_pct >= 0) AND (traffic_pct <= 100))),
    CONSTRAINT canary_deployments_one_definition_check CHECK (num_nonnulls(workflow_id, job_id) = 1),
    CONSTRAINT canary_deployments_status_check CHECK ((status = ANY (ARRAY['active'::text, 'promoting'::text, 'rolling_back'::text, 'completed'::text, 'rolled_back'::text])))
);

CREATE TABLE deployment_versions (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    environment text NOT NULL,
    runtime text NOT NULL,
    artifact_uri text NOT NULL,
    manifest jsonb DEFAULT '{}'::jsonb NOT NULL,
    checksum text DEFAULT ''::text NOT NULL,
    status text DEFAULT 'draft'::text NOT NULL,
    finalized_at timestamp with time zone,
    promoted_at timestamp with time zone,
    rollback_from_deployment_id uuid,
    created_by text DEFAULT ''::text NOT NULL,
    updated_by text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    strategy text DEFAULT 'direct'::text NOT NULL,
    canary_percent integer,
    canary_duration interval,
    CONSTRAINT deployment_versions_status_check CHECK ((status = ANY (ARRAY['draft'::text, 'finalized'::text, 'promoted'::text])))
);

CREATE TABLE endpoint_circuit_state (
    endpoint_url text NOT NULL,
    state text DEFAULT 'closed'::text NOT NULL,
    consecutive_failures integer DEFAULT 0 NOT NULL,
    opened_at timestamp with time zone,
    half_open_until timestamp with time zone,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT endpoint_circuit_state_state_check CHECK ((state = ANY (ARRAY['closed'::text, 'open'::text, 'half_open'::text])))
);

CREATE TABLE job_dependencies (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    depends_on_job_id uuid NOT NULL,
    condition text DEFAULT 'completed'::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT job_dependencies_cache_version_nn CHECK ((cache_version IS NOT NULL))
);

CREATE TABLE job_groups (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    slug text NOT NULL,
    description text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE job_memory (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    memory_key text NOT NULL,
    value jsonb NOT NULL,
    size_bytes integer DEFAULT 0 NOT NULL,
    ttl_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE job_versions (
    id uuid DEFAULT uuidv7() NOT NULL,
    job_id uuid NOT NULL,
    version integer NOT NULL,
    name text NOT NULL,
    slug text NOT NULL,
    description text,
    cron text,
    payload_schema jsonb,
    endpoint_url text NOT NULL,
    max_attempts integer NOT NULL,
    timeout_secs integer NOT NULL,
    webhook_url text,
    webhook_secret text,
    run_ttl_secs integer,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    max_concurrency integer,
    run_window_cron text,
    timezone text,
    rate_limit_max integer,
    rate_limit_window_secs integer,
    dedup_window_secs integer,
    fallback_endpoint_url text,
    tags jsonb DEFAULT '{}'::jsonb NOT NULL,
    retry_strategy text,
    retry_delays_secs integer[],
    environment_id uuid,
    group_id uuid,
    project_id uuid NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    version_id uuid,
    backwards_compatible boolean DEFAULT false NOT NULL,
    created_by text DEFAULT ''::text,
    updated_by text DEFAULT ''::text,
    default_run_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    max_concurrency_per_key integer,
    dlq_alert_threshold integer,
    queue_depth_alert_threshold integer,
    result_schema jsonb,
    retry_priority_boost integer DEFAULT 1 NOT NULL,
    cron_overlap_policy text DEFAULT 'allow'::text NOT NULL,
    poison_pill_threshold integer,
    debounce_window_secs integer,
    batch_window_secs integer,
    batch_max_size integer,
    dispatch_mode text DEFAULT 'http'::text NOT NULL,
    preferred_regions text[] DEFAULT '{}'::text[],
    queue_name text DEFAULT 'default'::text NOT NULL,
    on_complete_trigger_workflow text,
    on_complete_trigger_job text,
    on_complete_payload_mapping jsonb,
    on_failure_trigger_job text,
    on_failure_trigger_workflow text,
    on_failure_payload_mapping jsonb,
    paused boolean DEFAULT false NOT NULL,
    paused_at timestamp with time zone,
    pause_reason text,
    endpoint_signing_secret text DEFAULT ''::text NOT NULL,
    retry_policy jsonb,
    run_timeout_secs integer
);

CREATE TABLE jobs (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    slug text NOT NULL,
    description text,
    cron text,
    payload_schema jsonb,
    endpoint_url text NOT NULL,
    max_attempts integer DEFAULT 3 NOT NULL,
    timeout_secs integer DEFAULT 300 NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    webhook_url text,
    webhook_secret text,
    run_ttl_secs integer,
    version integer DEFAULT 1 NOT NULL,
    max_concurrency integer,
    run_window_cron text,
    timezone text,
    rate_limit_max integer,
    rate_limit_window_secs integer,
    dedup_window_secs integer,
    fallback_endpoint_url text,
    tags jsonb DEFAULT '{}'::jsonb NOT NULL,
    group_id uuid,
    retry_strategy text,
    retry_delays_secs integer[],
    environment_id uuid,
    created_by text,
    updated_by text,
    version_id uuid,
    version_policy text DEFAULT 'pin'::text NOT NULL
        CONSTRAINT jobs_version_policy_check CHECK (version_policy = 'pin'),
    backwards_compatible boolean DEFAULT false NOT NULL,
    default_run_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    max_concurrency_per_key integer,
    dlq_alert_threshold integer,
    queue_depth_alert_threshold integer,
    result_schema jsonb,
    debounce_window_secs integer DEFAULT 0 NOT NULL,
    batch_window_secs integer DEFAULT 0 NOT NULL,
    batch_max_size integer DEFAULT 0 NOT NULL,
    retry_priority_boost integer DEFAULT 1 NOT NULL,
    dispatch_mode text DEFAULT 'http'::text NOT NULL,
    preferred_regions text[] DEFAULT '{}'::text[],
    on_complete_trigger_workflow text,
    on_complete_payload_mapping jsonb,
    cron_overlap_policy text DEFAULT 'allow'::text NOT NULL,
    paused boolean DEFAULT false NOT NULL,
    paused_at timestamp with time zone,
    pause_reason text,
    poison_pill_threshold integer,
    on_complete_trigger_job text,
    on_failure_trigger_job text,
    on_failure_trigger_workflow text,
    on_failure_payload_mapping jsonb,
    queue_name text DEFAULT 'default'::text NOT NULL,
    endpoint_signing_secret text DEFAULT ''::text NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT jobs_cache_version_nn CHECK ((cache_version IS NOT NULL)),
    CONSTRAINT jobs_cron_overlap_policy_check CHECK ((cron_overlap_policy = ANY (ARRAY['allow'::text, 'skip'::text, 'cancel_running'::text]))),
    CONSTRAINT jobs_dispatch_mode_check CHECK ((dispatch_mode = ANY (ARRAY['http'::text, 'worker'::text]))),
    retry_policy jsonb,
    run_timeout_secs integer,
    -- A buffered trigger fires within a day, which is what lets the sweep drop one a day late.
    CONSTRAINT jobs_trigger_window_check CHECK ((debounce_window_secs <= 86400) AND (batch_window_secs <= 86400))
);

ALTER TABLE ONLY canary_deployments
    ADD CONSTRAINT canary_deployments_pkey PRIMARY KEY (id);

ALTER TABLE ONLY deployment_versions
    ADD CONSTRAINT deployment_versions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY endpoint_circuit_state
    ADD CONSTRAINT endpoint_circuit_state_pkey PRIMARY KEY (endpoint_url);

ALTER TABLE ONLY job_dependencies
    ADD CONSTRAINT job_dependencies_job_id_depends_on_job_id_key UNIQUE (job_id, depends_on_job_id);

ALTER TABLE ONLY job_dependencies
    ADD CONSTRAINT job_dependencies_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_groups
    ADD CONSTRAINT job_groups_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_groups
    ADD CONSTRAINT job_groups_project_id_slug_key UNIQUE (project_id, slug);

ALTER TABLE ONLY job_memory
    ADD CONSTRAINT job_memory_project_id_job_id_memory_key_key UNIQUE (project_id, job_id, memory_key);

ALTER TABLE ONLY job_memory
    ADD CONSTRAINT job_memory_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_versions
    ADD CONSTRAINT job_versions_job_id_version_key UNIQUE (job_id, version);

ALTER TABLE ONLY job_versions
    ADD CONSTRAINT job_versions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_project_id_slug_key UNIQUE (project_id, slug);

CREATE UNIQUE INDEX idx_canary_deployments_active_workflow ON canary_deployments USING btree (workflow_id) WHERE (status = 'active'::text);
CREATE UNIQUE INDEX idx_canary_deployments_active_job ON canary_deployments (job_id) WHERE status = 'active';
CREATE INDEX idx_canary_deployments_job_latest ON canary_deployments (job_id, created_at DESC) WHERE job_id IS NOT NULL;

CREATE INDEX idx_canary_deployments_project ON canary_deployments USING btree (project_id, environment_id, status);

CREATE INDEX idx_deployment_versions_project_env_created ON deployment_versions USING btree (project_id, environment_id, environment, created_at DESC);

CREATE UNIQUE INDEX idx_deployment_versions_single_promoted ON deployment_versions USING btree (project_id, environment_id, environment) NULLS NOT DISTINCT WHERE (promoted_at IS NOT NULL);

CREATE INDEX idx_endpoint_circuit_state_state ON endpoint_circuit_state USING btree (state);

CREATE INDEX idx_job_dependencies_depends_on_job_id ON job_dependencies USING btree (depends_on_job_id);

CREATE INDEX idx_job_dependencies_job_id ON job_dependencies USING btree (job_id);

CREATE INDEX idx_job_memory_ttl ON job_memory USING btree (ttl_expires_at) WHERE (ttl_expires_at IS NOT NULL);

CREATE INDEX idx_jobs_default_run_metadata_gin ON jobs USING gin (default_run_metadata jsonb_path_ops);

CREATE INDEX idx_jobs_group_id ON jobs USING btree (group_id) WHERE (group_id IS NOT NULL);

CREATE INDEX idx_jobs_on_batch_window_secs_batch_max_size ON jobs USING btree (batch_window_secs, batch_max_size);

CREATE INDEX idx_jobs_project_enabled_created ON jobs USING btree (project_id, enabled, created_at DESC);

CREATE INDEX idx_jobs_tags ON jobs USING gin (tags);

CREATE UNIQUE INDEX idx_jobs_version_id ON jobs USING btree (version_id) WHERE (version_id IS NOT NULL);

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON job_dependencies FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

ALTER TABLE ONLY deployment_versions
    ADD CONSTRAINT deployment_versions_rollback_from_deployment_id_fkey FOREIGN KEY (rollback_from_deployment_id) REFERENCES deployment_versions(id) ON DELETE SET NULL;

ALTER TABLE ONLY canary_deployments
    ADD CONSTRAINT canary_deployments_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY job_dependencies
    ADD CONSTRAINT job_dependencies_depends_on_job_id_fkey FOREIGN KEY (depends_on_job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY job_dependencies
    ADD CONSTRAINT job_dependencies_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY secrets
    ADD CONSTRAINT secrets_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY job_versions
    ADD CONSTRAINT job_versions_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_environment_id_fkey FOREIGN KEY (environment_id) REFERENCES environments(id);

ALTER TABLE ONLY deployment_versions
    ADD CONSTRAINT deployment_versions_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id) ON DELETE CASCADE;

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_group_id_fkey FOREIGN KEY (group_id) REFERENCES job_groups(id);

-- A job in an archived environment stays paused, whatever writes it.
CREATE FUNCTION keep_archived_environment_job_paused() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF NOT NEW.paused AND NEW.environment_id IS NOT NULL
       AND EXISTS (SELECT 1 FROM environments e WHERE e.id = NEW.environment_id AND e.archived_at IS NOT NULL) THEN
        NEW.paused := TRUE;
        NEW.paused_at := now();
        NEW.pause_reason := 'environment archived';
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER jobs_keep_archived_environment_paused BEFORE INSERT OR UPDATE OF paused, environment_id ON jobs
    FOR EACH ROW EXECUTE FUNCTION keep_archived_environment_job_paused();
