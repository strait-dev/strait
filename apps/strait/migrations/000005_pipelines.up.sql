-- Workflow definitions, their versions, runs, steps, approvals, and progression events.

CREATE SEQUENCE workflow_progression_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE TABLE compensation_runs (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_run_id uuid NOT NULL,
    step_run_id uuid NOT NULL,
    step_ref text NOT NULL,
    compensation_job_id uuid NOT NULL,
    job_run_id uuid,
    status text DEFAULT 'pending'::text NOT NULL,
    input jsonb,
    output jsonb,
    error text,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE workflow_policies (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    max_fan_out integer DEFAULT 0 NOT NULL,
    max_depth integer DEFAULT 0 NOT NULL,
    forbidden_step_types text[] DEFAULT '{}'::text[] NOT NULL,
    require_approval_for_deploy boolean DEFAULT false NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE workflow_progression_event_claims (
    event_id bigint NOT NULL,
    locked_at timestamp with time zone DEFAULT now() NOT NULL,
    attempts integer DEFAULT 1 NOT NULL
);

CREATE TABLE workflow_progression_event_processed (
    event_id bigint NOT NULL,
    processed_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE workflow_progression_events (
    id bigint NOT NULL,
    workflow_run_id uuid NOT NULL,
    step_run_id uuid NOT NULL,
    step_ref text NOT NULL,
    status text NOT NULL,
    locked_at timestamp with time zone,
    processed_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE workflow_run_labels (
    workflow_run_id uuid NOT NULL,
    label_key text NOT NULL,
    label_value text NOT NULL
);

CREATE TABLE workflow_runs (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    status text DEFAULT 'pending'::text NOT NULL,
    triggered_by text DEFAULT 'manual'::text NOT NULL,
    payload jsonb,
    error text,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    workflow_version integer DEFAULT 1 NOT NULL,
    max_parallel_steps integer DEFAULT 0 NOT NULL,
    retry_of_run_id uuid,
    parent_workflow_run_id uuid,
    created_by text,
    workflow_version_id text,
    tags jsonb DEFAULT '{}'::jsonb NOT NULL,
    parent_step_run_id uuid,
    trace_context jsonb,
    workflow_snapshot_id uuid,
    expected_completion_at timestamp with time zone,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT workflow_runs_cache_version_nn CHECK ((cache_version IS NOT NULL))
)
WITH (fillfactor='85', autovacuum_vacuum_scale_factor='0.02', autovacuum_analyze_scale_factor='0.01');

CREATE TABLE workflow_simulations (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    user_id text NOT NULL,
    mode text DEFAULT 'dry_run'::text NOT NULL,
    payload jsonb,
    failure_inject jsonb,
    result jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE workflow_snapshots (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_id uuid NOT NULL,
    version_id text DEFAULT ''::text NOT NULL,
    version integer DEFAULT 1 NOT NULL,
    definition jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    definition_hash text DEFAULT ''::text NOT NULL,
    project_id uuid,
    environment_id uuid
);

CREATE TABLE workflow_step_approvals (
    id text NOT NULL,
    workflow_run_id uuid NOT NULL,
    workflow_step_run_id uuid NOT NULL,
    approvers text[] DEFAULT '{}'::text[] NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    approved_by text,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    approved_at timestamp with time zone,
    expires_at timestamp with time zone,
    error text
);

CREATE TABLE workflow_step_decisions (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_run_id uuid NOT NULL,
    step_run_id uuid NOT NULL,
    step_ref text NOT NULL,
    decision_type text NOT NULL,
    decision text NOT NULL,
    explanation text NOT NULL,
    details jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE workflow_step_runs (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_run_id uuid NOT NULL,
    workflow_step_id uuid NOT NULL,
    step_ref text NOT NULL,
    job_run_id uuid,
    status text DEFAULT 'pending'::text NOT NULL,
    deps_completed integer DEFAULT 0 NOT NULL,
    deps_required integer DEFAULT 0 NOT NULL,
    output jsonb,
    error text,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    attempt integer DEFAULT 1 NOT NULL,
    cache_version bigint DEFAULT 1 NOT NULL,
    CONSTRAINT workflow_step_runs_cache_version_nn CHECK ((cache_version IS NOT NULL))
)
WITH (fillfactor='85', autovacuum_vacuum_scale_factor='0.02', autovacuum_analyze_scale_factor='0.01');

CREATE TABLE workflow_steps (
    id uuid DEFAULT uuidv7() NOT NULL,
    workflow_id uuid NOT NULL,
    job_id uuid,
    step_ref text NOT NULL,
    depends_on text[] DEFAULT '{}'::text[] NOT NULL,
    condition jsonb,
    on_failure text DEFAULT 'fail_workflow'::text NOT NULL,
    payload jsonb,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    step_type text DEFAULT 'job'::text NOT NULL,
    approval_timeout_secs integer DEFAULT 0 NOT NULL,
    approval_approvers text[] DEFAULT '{}'::text[] NOT NULL,
    retry_max_attempts integer DEFAULT 0 NOT NULL,
    retry_backoff text DEFAULT 'exponential'::text NOT NULL,
    retry_initial_delay_secs integer DEFAULT 1 NOT NULL,
    retry_max_delay_secs integer DEFAULT 3600 NOT NULL,
    timeout_secs_override integer DEFAULT 0 NOT NULL,
    output_transform text DEFAULT ''::text NOT NULL,
    sub_workflow_id uuid,
    max_nesting_depth integer DEFAULT 0 NOT NULL,
    event_key text,
    event_timeout_secs integer DEFAULT 3600 NOT NULL,
    event_notify_url text,
    event_emit_key text,
    sleep_duration_secs integer DEFAULT 0 NOT NULL,
    concurrency_key text DEFAULT ''::text NOT NULL,
    resource_class text DEFAULT 'small'::text NOT NULL,
    cost_gate_threshold_microusd bigint,
    cost_gate_timeout_secs integer,
    cost_gate_default_action text,
    expected_duration_secs integer DEFAULT 0 NOT NULL,
    stage_notifications jsonb,
    compensation_job_id uuid,
    compensation_timeout_secs integer DEFAULT 30 NOT NULL
);

-- Workflow version snapshot ids are built from the workflow id, the version number and the
-- step ref ("<workflow>:v<n>:<step>"), so these columns are text.
CREATE TABLE workflow_version_steps (
    id text NOT NULL,
    workflow_version_id text NOT NULL,
    job_id uuid,
    step_ref text NOT NULL,
    depends_on text[] DEFAULT '{}'::text[] NOT NULL,
    condition jsonb,
    on_failure text DEFAULT 'fail_workflow'::text NOT NULL,
    payload jsonb,
    step_type text DEFAULT 'job'::text NOT NULL,
    approval_timeout_secs integer DEFAULT 0 NOT NULL,
    approval_approvers text[] DEFAULT '{}'::text[] NOT NULL,
    retry_max_attempts integer DEFAULT 0 NOT NULL,
    retry_backoff text DEFAULT 'exponential'::text NOT NULL,
    retry_initial_delay_secs integer DEFAULT 1 NOT NULL,
    retry_max_delay_secs integer DEFAULT 3600 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    timeout_secs_override integer DEFAULT 0 NOT NULL,
    output_transform text DEFAULT ''::text NOT NULL,
    sub_workflow_id uuid,
    max_nesting_depth integer DEFAULT 0 NOT NULL,
    event_key text,
    event_timeout_secs integer DEFAULT 3600 NOT NULL,
    event_notify_url text,
    event_emit_key text,
    sleep_duration_secs integer DEFAULT 0 NOT NULL,
    concurrency_key text DEFAULT ''::text NOT NULL,
    resource_class text DEFAULT 'small'::text NOT NULL,
    cost_gate_threshold_microusd bigint,
    cost_gate_timeout_secs integer,
    cost_gate_default_action text,
    expected_duration_secs integer DEFAULT 0 NOT NULL,
    stage_notifications jsonb,
    compensation_job_id uuid,
    compensation_timeout_secs integer DEFAULT 30 NOT NULL
);

CREATE TABLE workflow_versions (
    id text NOT NULL,
    workflow_id uuid NOT NULL,
    version integer NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    name text NOT NULL,
    slug text NOT NULL,
    description text,
    enabled boolean NOT NULL,
    timeout_secs integer NOT NULL,
    max_concurrent_runs integer NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    max_parallel_steps integer DEFAULT 0 NOT NULL,
    cron text,
    cron_timezone text,
    skip_if_running boolean DEFAULT false NOT NULL,
    version_id text,
    backwards_compatible boolean DEFAULT false NOT NULL,
    created_by text DEFAULT ''::text,
    updated_by text DEFAULT ''::text
);

CREATE TABLE workflows (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    name text NOT NULL,
    slug text NOT NULL,
    description text,
    enabled boolean DEFAULT true NOT NULL,
    version integer DEFAULT 1 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    timeout_secs integer DEFAULT 0 NOT NULL,
    max_concurrent_runs integer DEFAULT 0 NOT NULL,
    max_parallel_steps integer DEFAULT 0 NOT NULL,
    cron text,
    cron_timezone text,
    skip_if_running boolean DEFAULT false NOT NULL,
    created_by text,
    updated_by text,
    version_id text,
    version_policy text DEFAULT 'pin'::text NOT NULL,
    tags jsonb DEFAULT '{}'::jsonb NOT NULL,
    backwards_compatible boolean DEFAULT false NOT NULL
);

ALTER SEQUENCE workflow_progression_events_id_seq OWNED BY workflow_progression_events.id;

ALTER TABLE ONLY workflow_progression_events ALTER COLUMN id SET DEFAULT nextval('workflow_progression_events_id_seq'::regclass);

ALTER TABLE ONLY compensation_runs
    ADD CONSTRAINT compensation_runs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_policies
    ADD CONSTRAINT workflow_policies_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_policies
    ADD CONSTRAINT workflow_policies_project_id_key UNIQUE (project_id);

ALTER TABLE ONLY workflow_progression_event_claims
    ADD CONSTRAINT workflow_progression_event_claims_pkey PRIMARY KEY (event_id);

ALTER TABLE ONLY workflow_progression_event_processed
    ADD CONSTRAINT workflow_progression_event_processed_pkey PRIMARY KEY (event_id);

ALTER TABLE ONLY workflow_progression_events
    ADD CONSTRAINT workflow_progression_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_progression_events
    ADD CONSTRAINT workflow_progression_events_step_run_id_status_key UNIQUE (step_run_id, status);

ALTER TABLE ONLY workflow_run_labels
    ADD CONSTRAINT workflow_run_labels_pkey PRIMARY KEY (workflow_run_id, label_key);

ALTER TABLE ONLY workflow_runs
    ADD CONSTRAINT workflow_runs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_simulations
    ADD CONSTRAINT workflow_simulations_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_snapshots
    ADD CONSTRAINT workflow_snapshots_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_step_approvals
    ADD CONSTRAINT workflow_step_approvals_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_step_approvals
    ADD CONSTRAINT workflow_step_approvals_workflow_step_run_id_key UNIQUE (workflow_step_run_id);

ALTER TABLE ONLY workflow_step_decisions
    ADD CONSTRAINT workflow_step_decisions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_step_runs
    ADD CONSTRAINT workflow_step_runs_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_step_runs
    ADD CONSTRAINT workflow_step_runs_workflow_run_id_step_ref_key UNIQUE (workflow_run_id, step_ref);

ALTER TABLE ONLY workflow_steps
    ADD CONSTRAINT workflow_steps_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_steps
    ADD CONSTRAINT workflow_steps_workflow_id_step_ref_key UNIQUE (workflow_id, step_ref);

ALTER TABLE ONLY workflow_version_steps
    ADD CONSTRAINT workflow_version_steps_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_version_steps
    ADD CONSTRAINT workflow_version_steps_workflow_version_id_step_ref_key UNIQUE (workflow_version_id, step_ref);

ALTER TABLE ONLY workflow_versions
    ADD CONSTRAINT workflow_versions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_versions
    ADD CONSTRAINT workflow_versions_workflow_id_version_key UNIQUE (workflow_id, version);

ALTER TABLE ONLY workflows
    ADD CONSTRAINT workflows_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflows
    ADD CONSTRAINT workflows_project_id_slug_key UNIQUE (project_id, slug);

CREATE INDEX idx_compensation_runs_workflow_run ON compensation_runs USING btree (workflow_run_id);

CREATE INDEX idx_step_decisions_step_run_id ON workflow_step_decisions USING btree (step_run_id);

CREATE INDEX idx_step_runs_job_run ON workflow_step_runs USING btree (job_run_id) WHERE (job_run_id IS NOT NULL);

CREATE INDEX idx_step_runs_workflow_run_status ON workflow_step_runs USING btree (workflow_run_id, status);

CREATE INDEX idx_workflow_progression_event_processed_cleanup ON workflow_progression_event_processed USING btree (processed_at, event_id);

CREATE INDEX idx_workflow_progression_events_claim ON workflow_progression_events USING btree (created_at) WHERE (processed_at IS NULL);

CREATE INDEX idx_workflow_progression_events_processed_cleanup ON workflow_progression_events USING btree (processed_at, id) WHERE (processed_at IS NOT NULL);

CREATE INDEX idx_workflow_run_labels_key_value ON workflow_run_labels USING btree (label_key, label_value);

-- One run per schedule fire time. A fire that outlived its claim and the one that took the claim
-- over both reach the insert, and the second is refused. Runs without the tag never collide.
CREATE UNIQUE INDEX idx_workflow_runs_cron_fire_key ON workflow_runs USING btree (project_id, workflow_id, ((tags ->> 'cron_fire_key'::text))) WHERE (triggered_by = 'cron'::text);

CREATE INDEX idx_workflow_runs_expected_completion ON workflow_runs USING btree (expected_completion_at) WHERE (status = 'running'::text);

CREATE INDEX idx_workflow_runs_parent_step_run_id ON workflow_runs USING btree (parent_step_run_id);

CREATE INDEX idx_workflow_runs_parent_workflow_run_id ON workflow_runs USING btree (parent_workflow_run_id) WHERE (parent_workflow_run_id IS NOT NULL);

CREATE INDEX idx_workflow_runs_project_created ON workflow_runs USING btree (project_id, created_at DESC);

CREATE INDEX idx_workflow_runs_project_status ON workflow_runs USING btree (project_id, status);

CREATE INDEX idx_workflow_runs_environment ON workflow_runs USING btree (project_id, environment_id, created_at DESC) WHERE (environment_id IS NOT NULL);

CREATE INDEX idx_workflow_runs_retry_of_run_id ON workflow_runs USING btree (retry_of_run_id) WHERE (retry_of_run_id IS NOT NULL);

CREATE INDEX idx_workflow_runs_status_expires ON workflow_runs USING btree (status, expires_at) WHERE (expires_at IS NOT NULL);

CREATE INDEX idx_workflow_runs_status_finished ON workflow_runs USING btree (status, finished_at) WHERE (finished_at IS NOT NULL);

CREATE INDEX idx_workflow_runs_tags ON workflow_runs USING gin (tags);

CREATE INDEX idx_workflow_runs_workflow_status_created ON workflow_runs USING btree (workflow_id, status, created_at);

CREATE INDEX idx_workflow_simulations_user ON workflow_simulations USING btree (user_id, workflow_id, created_at DESC);

CREATE UNIQUE INDEX idx_workflow_snapshots_wf_version_definition ON workflow_snapshots USING btree (workflow_id, version_id, definition_hash) WHERE (version_id <> ''::text);

CREATE INDEX idx_workflow_snapshots_workflow_id ON workflow_snapshots USING btree (workflow_id);

CREATE INDEX idx_workflow_step_approvals_status_expires ON workflow_step_approvals USING btree (status, expires_at);

CREATE INDEX idx_workflow_step_decisions_run_created ON workflow_step_decisions USING btree (workflow_run_id, created_at DESC);

CREATE INDEX idx_workflow_step_decisions_step ON workflow_step_decisions USING btree (workflow_run_id, step_ref, created_at DESC);

CREATE INDEX idx_workflow_step_runs_workflow_step_id ON workflow_step_runs USING btree (workflow_step_id);

CREATE INDEX idx_workflow_steps_job_id ON workflow_steps USING btree (job_id);

CREATE INDEX idx_workflow_steps_workflow_id ON workflow_steps USING btree (workflow_id);

CREATE INDEX idx_workflow_version_steps_version_id ON workflow_version_steps USING btree (workflow_version_id);

CREATE INDEX idx_workflow_versions_workflow_id ON workflow_versions USING btree (workflow_id);

CREATE INDEX idx_workflows_enabled_cron ON workflows USING btree (enabled, cron) WHERE ((cron IS NOT NULL) AND (cron <> ''::text));

CREATE INDEX idx_workflows_project_id ON workflows USING btree (project_id, environment_id);

CREATE INDEX idx_workflows_tags ON workflows USING gin (tags);

CREATE UNIQUE INDEX idx_workflows_version_id ON workflows USING btree (version_id) WHERE (version_id IS NOT NULL);

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON workflow_runs FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON workflow_step_runs FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

ALTER TABLE ONLY canary_deployments
    ADD CONSTRAINT canary_deployments_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE;

ALTER TABLE ONLY compensation_runs
    ADD CONSTRAINT compensation_runs_compensation_job_id_fkey FOREIGN KEY (compensation_job_id) REFERENCES jobs(id);

ALTER TABLE ONLY compensation_runs
    ADD CONSTRAINT compensation_runs_workflow_run_id_fkey FOREIGN KEY (workflow_run_id) REFERENCES workflow_runs(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_progression_event_claims
    ADD CONSTRAINT workflow_progression_event_claims_event_id_fkey FOREIGN KEY (event_id) REFERENCES workflow_progression_events(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_progression_event_processed
    ADD CONSTRAINT workflow_progression_event_processed_event_id_fkey FOREIGN KEY (event_id) REFERENCES workflow_progression_events(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_run_labels
    ADD CONSTRAINT workflow_run_labels_workflow_run_id_fkey FOREIGN KEY (workflow_run_id) REFERENCES workflow_runs(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_runs
    ADD CONSTRAINT workflow_runs_parent_step_run_id_fkey FOREIGN KEY (parent_step_run_id) REFERENCES workflow_step_runs(id);

ALTER TABLE ONLY workflow_runs
    ADD CONSTRAINT workflow_runs_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES workflows(id);

ALTER TABLE ONLY workflow_runs
    ADD CONSTRAINT workflow_runs_workflow_snapshot_id_fkey FOREIGN KEY (workflow_snapshot_id) REFERENCES workflow_snapshots(id);

ALTER TABLE ONLY workflow_simulations
    ADD CONSTRAINT workflow_simulations_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_snapshots
    ADD CONSTRAINT workflow_snapshots_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_step_approvals
    ADD CONSTRAINT workflow_step_approvals_workflow_run_id_fkey FOREIGN KEY (workflow_run_id) REFERENCES workflow_runs(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_step_approvals
    ADD CONSTRAINT workflow_step_approvals_workflow_step_run_id_fkey FOREIGN KEY (workflow_step_run_id) REFERENCES workflow_step_runs(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_step_decisions
    ADD CONSTRAINT workflow_step_decisions_step_run_id_fkey FOREIGN KEY (step_run_id) REFERENCES workflow_step_runs(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_step_decisions
    ADD CONSTRAINT workflow_step_decisions_workflow_run_id_fkey FOREIGN KEY (workflow_run_id) REFERENCES workflow_runs(id) ON DELETE CASCADE;

-- safety-ok: today's pipeline step rows keep their keys until P5 rebuilds them as pipeline_step_runs without any
ALTER TABLE ONLY workflow_step_runs
    ADD CONSTRAINT workflow_step_runs_workflow_run_id_fkey FOREIGN KEY (workflow_run_id) REFERENCES workflow_runs(id) ON DELETE CASCADE;

-- safety-ok: today's pipeline step rows keep their keys until P5 rebuilds them as pipeline_step_runs without any
ALTER TABLE ONLY workflow_step_runs
    ADD CONSTRAINT workflow_step_runs_workflow_step_id_fkey FOREIGN KEY (workflow_step_id) REFERENCES workflow_steps(id);

-- safety-ok: today's workflow_steps is the small table of pipeline step definitions; the v2 step journal of that name arrives in P5 without keys
ALTER TABLE ONLY workflow_steps
    ADD CONSTRAINT workflow_steps_compensation_job_id_fkey FOREIGN KEY (compensation_job_id) REFERENCES jobs(id);

-- safety-ok: today's workflow_steps is the small table of pipeline step definitions; the v2 step journal of that name arrives in P5 without keys
ALTER TABLE ONLY workflow_steps
    ADD CONSTRAINT workflow_steps_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id);

-- safety-ok: today's workflow_steps is the small table of pipeline step definitions; the v2 step journal of that name arrives in P5 without keys
ALTER TABLE ONLY workflow_steps
    ADD CONSTRAINT workflow_steps_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_version_steps
    ADD CONSTRAINT workflow_version_steps_compensation_job_id_fkey FOREIGN KEY (compensation_job_id) REFERENCES jobs(id);

ALTER TABLE ONLY workflow_version_steps
    ADD CONSTRAINT workflow_version_steps_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id);

ALTER TABLE ONLY workflow_version_steps
    ADD CONSTRAINT workflow_version_steps_workflow_version_id_fkey FOREIGN KEY (workflow_version_id) REFERENCES workflow_versions(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_versions
    ADD CONSTRAINT workflow_versions_workflow_id_fkey FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflows
    ADD CONSTRAINT workflows_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id);
