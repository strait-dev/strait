-- Jobs, their versions, groups, secrets, memory, canaries, and endpoint circuits.

CREATE FUNCTION fanout_job_config_to_runs() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    affected_count INT;
BEGIN
    IF NEW.enabled IS DISTINCT FROM OLD.enabled
       OR NEW.paused IS DISTINCT FROM OLD.paused
       OR NEW.max_concurrency IS DISTINCT FROM OLD.max_concurrency
       OR NEW.max_concurrency_per_key IS DISTINCT FROM OLD.max_concurrency_per_key THEN
        WITH bounded AS (
            SELECT id FROM job_runs
            WHERE job_id = NEW.id
              AND status IN ('queued', 'scheduled')
            LIMIT 10000
        )
        UPDATE job_runs
        SET job_enabled = NEW.enabled,
            job_paused = NEW.paused,
            job_max_concurrency = NEW.max_concurrency,
            job_max_concurrency_per_key = NEW.max_concurrency_per_key
        WHERE id IN (SELECT id FROM bounded);

        GET DIAGNOSTICS affected_count = ROW_COUNT;
        IF affected_count >= 10000 THEN
            RAISE NOTICE 'fanout_job_config_to_runs: hit 10000-row limit for job_id=%, remaining rows need manual update', NEW.id;
        END IF;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION trg_jobs_fanout_to_queue() RETURNS trigger
    LANGUAGE plpgsql
    SET search_path TO 'public', 'pg_catalog'
    AS $$
DECLARE
    affected int;
BEGIN
    IF NEW.enabled IS DISTINCT FROM OLD.enabled
       OR NEW.paused IS DISTINCT FROM OLD.paused
       OR NEW.max_concurrency IS DISTINCT FROM OLD.max_concurrency
       OR NEW.max_concurrency_per_key IS DISTINCT FROM OLD.max_concurrency_per_key
       OR NEW.queue_name IS DISTINCT FROM OLD.queue_name
       OR NEW.execution_mode IS DISTINCT FROM OLD.execution_mode
       OR NEW.environment_id IS DISTINCT FROM OLD.environment_id
    THEN
        LOOP
            UPDATE job_run_queue
            SET job_enabled = NEW.enabled,
                job_paused = NEW.paused,
                job_max_concurrency = NEW.max_concurrency,
                job_max_concurrency_per_key = NEW.max_concurrency_per_key,
                queue_name = NEW.queue_name,
                execution_mode = NEW.execution_mode
            WHERE run_id IN (
                SELECT run_id FROM job_run_queue
                WHERE job_id = NEW.id
                  AND (job_enabled IS DISTINCT FROM NEW.enabled
                       OR job_paused IS DISTINCT FROM NEW.paused
                       OR job_max_concurrency IS DISTINCT FROM NEW.max_concurrency
                       OR job_max_concurrency_per_key IS DISTINCT FROM NEW.max_concurrency_per_key
                       OR queue_name IS DISTINCT FROM NEW.queue_name
                       OR execution_mode IS DISTINCT FROM NEW.execution_mode)
                ORDER BY run_id
                FOR UPDATE SKIP LOCKED
                LIMIT 1000
            );
            GET DIAGNOSTICS affected = ROW_COUNT;
            EXIT WHEN affected < 1000;
        END LOOP;

        LOOP
            UPDATE queue_entries
            SET job_enabled = NEW.enabled,
                job_paused = NEW.paused,
                job_max_concurrency = NEW.max_concurrency,
                job_max_concurrency_per_key = NEW.max_concurrency_per_key,
                queue_name = COALESCE(NULLIF(NEW.queue_name, ''), 'default'),
                execution_mode = COALESCE(NULLIF(NEW.execution_mode, ''), 'http'),
                environment_id = NEW.environment_id,
                updated_at = NOW()
            WHERE run_id IN (
                SELECT run_id FROM queue_entries
                WHERE job_id = NEW.id
                  AND status IN ('ready', 'leased')
                  AND (job_enabled IS DISTINCT FROM NEW.enabled
                       OR job_paused IS DISTINCT FROM NEW.paused
                       OR job_max_concurrency IS DISTINCT FROM NEW.max_concurrency
                       OR job_max_concurrency_per_key IS DISTINCT FROM NEW.max_concurrency_per_key
                       OR queue_name IS DISTINCT FROM COALESCE(NULLIF(NEW.queue_name, ''), 'default')
                       OR execution_mode IS DISTINCT FROM COALESCE(NULLIF(NEW.execution_mode, ''), 'http')
                       OR environment_id IS DISTINCT FROM NEW.environment_id)
                ORDER BY run_id
                FOR UPDATE SKIP LOCKED
                LIMIT 1000
            );
            GET DIAGNOSTICS affected = ROW_COUNT;
            EXIT WHEN affected < 1000;
        END LOOP;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TABLE canary_deployments (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_id uuid NOT NULL,
    project_id uuid NOT NULL,
    source_version integer NOT NULL,
    target_version integer NOT NULL,
    traffic_pct integer DEFAULT 0 NOT NULL,
    status text DEFAULT 'active'::text NOT NULL,
    auto_promote_config jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    completed_at timestamp with time zone,
    CONSTRAINT canary_deployments_traffic_pct_check CHECK (((traffic_pct >= 0) AND (traffic_pct <= 100)))
);

CREATE TABLE deployment_versions (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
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
    created_at timestamp with time zone DEFAULT now() NOT NULL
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
    memory_key text NOT NULL,
    value jsonb NOT NULL,
    size_bytes integer DEFAULT 0 NOT NULL,
    ttl_expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE job_secrets (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    job_id uuid,
    environment text DEFAULT 'dev'::text NOT NULL,
    secret_key text NOT NULL,
    encrypted_value text NOT NULL,
    key_version integer DEFAULT 1 NOT NULL,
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
    execution_window_cron text,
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
    project_id uuid,
    enabled boolean DEFAULT true NOT NULL,
    version_id text,
    backwards_compatible boolean DEFAULT false NOT NULL,
    created_by text DEFAULT ''::text,
    updated_by text DEFAULT ''::text,
    default_run_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    max_concurrency_per_key integer,
    rate_limit_keys jsonb DEFAULT '[]'::jsonb NOT NULL,
    dlq_alert_threshold integer,
    queue_depth_alert_threshold integer,
    result_schema jsonb,
    retry_priority_boost integer DEFAULT 1 NOT NULL,
    cron_overlap_policy text DEFAULT 'allow'::text NOT NULL,
    poison_pill_threshold integer,
    debounce_window_secs integer,
    batch_window_secs integer,
    batch_max_size integer,
    execution_mode text DEFAULT 'http'::text NOT NULL,
    preferred_regions text[] DEFAULT '{}'::text[] NOT NULL,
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
    endpoint_signing_secret text DEFAULT ''::text NOT NULL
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
    execution_window_cron text,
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
    version_id text,
    version_policy text DEFAULT 'pin'::text NOT NULL,
    backwards_compatible boolean DEFAULT false NOT NULL,
    default_run_metadata jsonb DEFAULT '{}'::jsonb NOT NULL,
    max_concurrency_per_key integer,
    rate_limit_keys jsonb DEFAULT '[]'::jsonb NOT NULL,
    dlq_alert_threshold integer,
    queue_depth_alert_threshold integer,
    result_schema jsonb,
    debounce_window_secs integer DEFAULT 0 NOT NULL,
    batch_window_secs integer DEFAULT 0 NOT NULL,
    batch_max_size integer DEFAULT 0 NOT NULL,
    retry_priority_boost integer DEFAULT 1 NOT NULL,
    execution_mode text DEFAULT 'http'::text NOT NULL,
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
    CONSTRAINT jobs_execution_mode_check CHECK ((execution_mode = ANY (ARRAY['http'::text, 'worker'::text])))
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
    ADD CONSTRAINT job_memory_job_id_memory_key_key UNIQUE (job_id, memory_key);

ALTER TABLE ONLY job_memory
    ADD CONSTRAINT job_memory_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_secrets
    ADD CONSTRAINT job_secrets_pkey PRIMARY KEY (id);

ALTER TABLE ONLY job_secrets
    ADD CONSTRAINT job_secrets_project_id_job_id_environment_secret_key_key UNIQUE (project_id, job_id, environment, secret_key);

ALTER TABLE ONLY job_versions
    ADD CONSTRAINT job_versions_job_id_version_key UNIQUE (job_id, version);

ALTER TABLE ONLY job_versions
    ADD CONSTRAINT job_versions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_project_id_slug_key UNIQUE (project_id, slug);

CREATE UNIQUE INDEX idx_canary_deployments_active_workflow ON canary_deployments USING btree (workflow_id) WHERE (status = 'active'::text);

CREATE INDEX idx_canary_deployments_project ON canary_deployments USING btree (project_id, status);

CREATE INDEX idx_deployment_versions_project_env_created ON deployment_versions USING btree (project_id, environment, created_at DESC);

CREATE UNIQUE INDEX idx_deployment_versions_single_promoted ON deployment_versions USING btree (project_id, environment) WHERE (promoted_at IS NOT NULL);

CREATE INDEX idx_endpoint_circuit_state_state ON endpoint_circuit_state USING btree (state);

CREATE INDEX idx_job_dependencies_depends_on_job_id ON job_dependencies USING btree (depends_on_job_id);

CREATE INDEX idx_job_dependencies_job_id ON job_dependencies USING btree (job_id);

CREATE INDEX idx_job_memory_job ON job_memory USING btree (job_id);

CREATE INDEX idx_job_memory_ttl ON job_memory USING btree (ttl_expires_at) WHERE (ttl_expires_at IS NOT NULL);

CREATE UNIQUE INDEX idx_job_secrets_global_unique ON job_secrets USING btree (project_id, environment, secret_key) WHERE (job_id IS NULL);

CREATE INDEX idx_job_secrets_job_id ON job_secrets USING btree (job_id);

CREATE INDEX idx_job_secrets_project_env ON job_secrets USING btree (project_id, environment);

CREATE INDEX idx_job_versions_job_id ON job_versions USING btree (job_id);

CREATE INDEX idx_jobs_default_run_metadata_gin ON jobs USING gin (default_run_metadata jsonb_path_ops);

CREATE INDEX idx_jobs_group_id ON jobs USING btree (group_id) WHERE (group_id IS NOT NULL);

CREATE INDEX idx_jobs_on_batch_window_secs_batch_max_size ON jobs USING btree (batch_window_secs, batch_max_size);

CREATE INDEX idx_jobs_project_enabled_created ON jobs USING btree (project_id, enabled, created_at DESC);

CREATE INDEX idx_jobs_tags ON jobs USING gin (tags);

CREATE UNIQUE INDEX idx_jobs_version_id ON jobs USING btree (version_id) WHERE (version_id IS NOT NULL);

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON job_dependencies FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER jobs_fanout_config_trg AFTER UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION fanout_job_config_to_runs();

CREATE TRIGGER trg_jobs_fanout_queue AFTER UPDATE ON jobs FOR EACH ROW EXECUTE FUNCTION trg_jobs_fanout_to_queue();

ALTER TABLE ONLY deployment_versions
    ADD CONSTRAINT deployment_versions_rollback_from_deployment_id_fkey FOREIGN KEY (rollback_from_deployment_id) REFERENCES deployment_versions(id) ON DELETE SET NULL;

ALTER TABLE ONLY job_dependencies
    ADD CONSTRAINT job_dependencies_depends_on_job_id_fkey FOREIGN KEY (depends_on_job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY job_dependencies
    ADD CONSTRAINT job_dependencies_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY job_secrets
    ADD CONSTRAINT job_secrets_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE;

ALTER TABLE ONLY job_versions
    ADD CONSTRAINT job_versions_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id);

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_environment_id_fkey FOREIGN KEY (environment_id) REFERENCES environments(id);

ALTER TABLE ONLY jobs
    ADD CONSTRAINT jobs_group_id_fkey FOREIGN KEY (group_id) REFERENCES job_groups(id);
