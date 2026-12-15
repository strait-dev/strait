SELECT set_config('app.platform_scope', 'on', true);

DROP VIEW pipeline_runs;
ALTER TABLE runs
    DROP COLUMN step_overrides,
    ADD COLUMN pipeline_snapshot_id uuid;

DROP TRIGGER pipeline_versions_never_change ON pipeline_versions;
DROP FUNCTION keep_pipeline_version();

CREATE TABLE pipeline_snapshots (
    id uuid DEFAULT uuidv7() NOT NULL,
    pipeline_id uuid NOT NULL,
    version_id text DEFAULT ''::text NOT NULL,
    version integer DEFAULT 1 NOT NULL,
    definition jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    definition_hash text DEFAULT ''::text NOT NULL,
    project_id uuid,
    environment_id uuid
);
ALTER TABLE pipeline_snapshots FORCE ROW LEVEL SECURITY;

CREATE TABLE pipeline_steps (
    id uuid DEFAULT uuidv7() NOT NULL,
    pipeline_id uuid NOT NULL,
    job_id uuid,
    step_ref text NOT NULL,
    depends_on text[] DEFAULT '{}'::text[] NOT NULL,
    condition jsonb,
    on_failure text DEFAULT 'fail_pipeline'::text NOT NULL,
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
    sub_pipeline_id uuid,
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
    compensation_timeout_secs integer DEFAULT 30 NOT NULL,
    event_filter_expr jsonb
);
ALTER TABLE pipeline_steps FORCE ROW LEVEL SECURITY;

CREATE TABLE pipeline_version_steps (
    id text NOT NULL,
    pipeline_version_id text NOT NULL,
    job_id uuid,
    step_ref text NOT NULL,
    depends_on text[] DEFAULT '{}'::text[] NOT NULL,
    condition jsonb,
    on_failure text DEFAULT 'fail_pipeline'::text NOT NULL,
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
    sub_pipeline_id uuid,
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
    compensation_timeout_secs integer DEFAULT 30 NOT NULL,
    pipeline_step_id uuid DEFAULT gen_random_uuid(),
    event_filter_expr jsonb
);
ALTER TABLE pipeline_version_steps FORCE ROW LEVEL SECURITY;
ALTER TABLE pipeline_snapshots
    ADD CONSTRAINT pipeline_snapshots_pkey PRIMARY KEY (id);
ALTER TABLE pipeline_steps
    ADD CONSTRAINT pipeline_steps_pipeline_id_step_ref_key UNIQUE (pipeline_id, step_ref);
ALTER TABLE pipeline_steps
    ADD CONSTRAINT pipeline_steps_pkey PRIMARY KEY (id);
ALTER TABLE pipeline_version_steps
    ADD CONSTRAINT pipeline_version_steps_pipeline_version_id_step_ref_key UNIQUE (pipeline_version_id, step_ref);
ALTER TABLE pipeline_version_steps
    ADD CONSTRAINT pipeline_version_steps_pkey PRIMARY KEY (id);

CREATE INDEX idx_pipeline_snapshots_pipeline_id ON pipeline_snapshots USING btree (pipeline_id);

CREATE UNIQUE INDEX idx_pipeline_snapshots_wf_version_definition ON pipeline_snapshots USING btree (pipeline_id, version_id, definition_hash) WHERE (version_id <> ''::text);

CREATE INDEX idx_pipeline_steps_job_id ON pipeline_steps USING btree (job_id);

CREATE INDEX idx_pipeline_steps_pipeline_id ON pipeline_steps USING btree (pipeline_id);

CREATE INDEX idx_pipeline_version_steps_version_id ON pipeline_version_steps USING btree (pipeline_version_id);
ALTER TABLE pipeline_snapshots
    ADD CONSTRAINT pipeline_snapshots_pipeline_id_fkey FOREIGN KEY (pipeline_id) REFERENCES pipelines(id) ON DELETE CASCADE;
ALTER TABLE pipeline_steps
    ADD CONSTRAINT pipeline_steps_compensation_job_id_fkey FOREIGN KEY (compensation_job_id) REFERENCES jobs(id);
ALTER TABLE pipeline_steps
    ADD CONSTRAINT pipeline_steps_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id);
ALTER TABLE pipeline_steps
    ADD CONSTRAINT pipeline_steps_pipeline_id_fkey FOREIGN KEY (pipeline_id) REFERENCES pipelines(id) ON DELETE CASCADE;
ALTER TABLE pipeline_version_steps
    ADD CONSTRAINT pipeline_version_steps_compensation_job_id_fkey FOREIGN KEY (compensation_job_id) REFERENCES jobs(id);
ALTER TABLE pipeline_version_steps
    ADD CONSTRAINT pipeline_version_steps_job_id_fkey FOREIGN KEY (job_id) REFERENCES jobs(id);
ALTER TABLE pipeline_version_steps
    ADD CONSTRAINT pipeline_version_steps_pipeline_version_id_fkey FOREIGN KEY (pipeline_version_id) REFERENCES pipeline_versions(id) ON DELETE CASCADE;
ALTER TABLE pipeline_snapshots ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_steps ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_version_steps ENABLE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON pipeline_snapshots USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON pipeline_steps USING ((EXISTS ( SELECT 1
   FROM pipelines w
  WHERE ((w.id = pipeline_steps.pipeline_id) AND ((w.project_id = rls_project_id()) OR rls_platform()))))) WITH CHECK ((EXISTS ( SELECT 1
   FROM pipelines w
  WHERE ((w.id = pipeline_steps.pipeline_id) AND ((w.project_id = rls_project_id()) OR rls_platform())))));

CREATE POLICY tenant_isolation ON pipeline_version_steps USING ((EXISTS ( SELECT 1
   FROM pipeline_versions wv
  WHERE ((wv.id = pipeline_version_steps.pipeline_version_id) AND ((wv.project_id = rls_project_id()) OR rls_platform())))));

ALTER TABLE pipeline_versions DROP COLUMN undo_on_failure;
ALTER TABLE pipeline_versions
    ADD COLUMN name text,
    ADD COLUMN slug text,
    ADD COLUMN description text,
    ADD COLUMN enabled boolean,
    ADD COLUMN timeout_secs integer,
    ADD COLUMN max_concurrent_runs integer,
    ADD COLUMN max_parallel_steps integer DEFAULT 0 NOT NULL,
    ADD COLUMN cron text,
    ADD COLUMN cron_timezone text,
    ADD COLUMN skip_if_running boolean DEFAULT false NOT NULL,
    ADD COLUMN undo_on_failure boolean DEFAULT false NOT NULL;
UPDATE pipeline_versions SET
    name = COALESCE(definition ->> 'name', ''),
    slug = COALESCE(definition ->> 'slug', ''),
    description = definition ->> 'description',
    enabled = COALESCE((definition ->> 'enabled')::boolean, false),
    timeout_secs = COALESCE((definition ->> 'timeout_secs')::integer, 0),
    max_concurrent_runs = COALESCE((definition ->> 'max_concurrent_runs')::integer, 0),
    max_parallel_steps = COALESCE((definition ->> 'max_parallel_steps')::integer, 0),
    cron = definition ->> 'cron',
    cron_timezone = definition ->> 'cron_timezone',
    skip_if_running = COALESCE(definition ->> 'cron_overlap_policy', 'allow') <> 'allow',
    undo_on_failure = COALESCE((definition ->> 'undo_on_failure')::boolean, false);

-- The document leaves out what is empty. These are the values of the columns that may not be null.
INSERT INTO pipeline_version_steps
SELECT s.*
FROM pipeline_versions v
CROSS JOIN LATERAL jsonb_array_elements(v.definition -> 'steps') WITH ORDINALITY e(step, place)
CROSS JOIN LATERAL jsonb_populate_record(NULL::pipeline_version_steps,
    '{"depends_on": [], "on_failure": "fail_pipeline", "step_type": "job", "approval_timeout_secs": 0,
      "approval_approvers": [], "retry_max_attempts": 0, "retry_backoff": "exponential",
      "retry_initial_delay_secs": 0, "retry_max_delay_secs": 0, "timeout_secs_override": 0,
      "output_transform": "", "max_nesting_depth": 0, "event_timeout_secs": 0, "sleep_duration_secs": 0,
      "concurrency_key": "", "resource_class": "small", "expected_duration_secs": 0,
      "compensation_timeout_secs": 0}'::jsonb
    || e.step
    || jsonb_build_object(
        'id', v.id || ':' || (e.step ->> 'step_ref'), 'pipeline_version_id', v.id, 'pipeline_step_id', e.step -> 'id',
        'created_at', v.created_at + e.place * interval '1 microsecond')) s;
INSERT INTO pipeline_steps (job_id, step_ref, depends_on, condition, on_failure, payload, step_type, approval_timeout_secs, approval_approvers, retry_max_attempts, retry_backoff, retry_initial_delay_secs, retry_max_delay_secs, created_at, timeout_secs_override, output_transform, sub_pipeline_id, max_nesting_depth, event_key, event_timeout_secs, event_notify_url, event_emit_key, sleep_duration_secs, concurrency_key, resource_class, cost_gate_threshold_microusd, cost_gate_timeout_secs, cost_gate_default_action, expected_duration_secs, stage_notifications, compensation_job_id, compensation_timeout_secs, event_filter_expr, id, pipeline_id)
SELECT s.job_id, s.step_ref, s.depends_on, s.condition, s.on_failure, s.payload, s.step_type, s.approval_timeout_secs, s.approval_approvers, s.retry_max_attempts, s.retry_backoff, s.retry_initial_delay_secs, s.retry_max_delay_secs, s.created_at, s.timeout_secs_override, s.output_transform, s.sub_pipeline_id, s.max_nesting_depth, s.event_key, s.event_timeout_secs, s.event_notify_url, s.event_emit_key, s.sleep_duration_secs, s.concurrency_key, s.resource_class, s.cost_gate_threshold_microusd, s.cost_gate_timeout_secs, s.cost_gate_default_action, s.expected_duration_secs, s.stage_notifications, s.compensation_job_id, s.compensation_timeout_secs, s.event_filter_expr, s.pipeline_step_id, w.id
FROM pipelines w
JOIN pipeline_versions v ON v.pipeline_id = w.id AND v.version = w.version
JOIN pipeline_version_steps s ON s.pipeline_version_id = v.id;

ALTER TABLE pipeline_versions
    ALTER COLUMN name SET NOT NULL,
    ALTER COLUMN slug SET NOT NULL,
    ALTER COLUMN enabled SET NOT NULL,
    ALTER COLUMN timeout_secs SET NOT NULL,
    ALTER COLUMN max_concurrent_runs SET NOT NULL,
    DROP COLUMN definition;

ALTER TABLE pipelines ADD COLUMN skip_if_running boolean DEFAULT false NOT NULL;
UPDATE pipelines SET skip_if_running = cron_overlap_policy <> 'allow';
ALTER TABLE pipelines
    DROP COLUMN cron_overlap_policy,
    DROP COLUMN draft_definition,
    DROP COLUMN draft_base_version,
    DROP COLUMN draft_updated_by,
    DROP COLUMN draft_updated_at;

-- security_invoker makes the caller's own rights and row level security on runs decide, not those of
-- the view's owner. index_state is here for the indexes of runs, which name it and never state.
CREATE VIEW pipeline_runs WITH (security_invoker = true) AS
SELECT r.id,
       r.definition_id AS pipeline_id,
       r.project_id,
       r.environment_id,
       r.state AS status,
       r.triggered_by,
       r.payload,
       r.error,
       r.started_at,
       r.finished_at,
       r.deadline_at AS expires_at,
       r.created_at,
       r.job_version AS pipeline_version,
       r.max_parallel_steps,
       r.replay_of_run_id AS retry_of_run_id,
       r.parent_run_id AS parent_pipeline_run_id,
       r.created_by,
       r.pipeline_version_id,
       r.tags,
       r.pipeline_step_run_id AS parent_step_run_id,
       r.trace_context,
       r.pipeline_snapshot_id,
       r.expected_completion_at,
       (extract(epoch FROM r.updated_at) * 1000000)::bigint AS cache_version,
       r.undo_state,
       r.failure_reason,
       COALESCE((SELECT v.undo_on_failure FROM pipeline_versions v
                 WHERE v.pipeline_id = r.definition_id AND v.version = r.job_version), false) AS undo_on_failure,
       CASE WHEN r.replay_of_run_id IS NOT NULL
            THEN (SELECT u.waits_for_undo_of FROM pipeline_undo_waits u WHERE u.run_id = r.id)
       END AS waits_for_undo_of,
       r.kind,
       r.index_state
FROM runs r
WHERE r.kind = 'pipeline'
WITH LOCAL CHECK OPTION;

ALTER VIEW pipeline_runs ALTER COLUMN kind SET DEFAULT 'pipeline';
ALTER VIEW pipeline_runs ALTER COLUMN status SET DEFAULT 'running';
ALTER VIEW pipeline_runs ALTER COLUMN max_parallel_steps SET DEFAULT 0;
