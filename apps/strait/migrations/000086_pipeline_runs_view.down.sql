SELECT set_config('app.platform_scope', 'on', true);
LOCK TABLE runs IN SHARE ROW EXCLUSIVE MODE;

DROP TRIGGER trg_runs_pipeline_delete_capture ON runs;
DROP TRIGGER trg_runs_pipeline_update_capture ON runs;
DROP TRIGGER trg_runs_pipeline_insert_capture ON runs;
DROP VIEW pipeline_runs;

CREATE TABLE pipeline_runs (
    id uuid DEFAULT uuidv7() NOT NULL,
    pipeline_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    status text DEFAULT 'running'::text NOT NULL,
    triggered_by text DEFAULT 'manual'::text NOT NULL,
    payload jsonb,
    error text,
    started_at timestamp with time zone,
    finished_at timestamp with time zone,
    expires_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    pipeline_version integer DEFAULT 1 NOT NULL,
    max_parallel_steps integer DEFAULT 0 NOT NULL,
    retry_of_run_id uuid,
    parent_pipeline_run_id uuid,
    created_by text,
    pipeline_version_id text,
    tags jsonb DEFAULT '{}'::jsonb NOT NULL,
    parent_step_run_id uuid,
    trace_context jsonb,
    pipeline_snapshot_id uuid,
    expected_completion_at timestamp with time zone,
    cache_version bigint DEFAULT 1 NOT NULL,
    undo_state text,
    failure_reason text,
    undo_on_failure boolean DEFAULT false NOT NULL,
    waits_for_undo_of uuid,
    CONSTRAINT pipeline_runs_cache_version_nn CHECK ((cache_version IS NOT NULL))
)
WITH (fillfactor='85', autovacuum_vacuum_scale_factor='0.02', autovacuum_analyze_scale_factor='0.01');

INSERT INTO pipeline_runs (
    id, pipeline_id, project_id, environment_id, status, triggered_by, payload, error, started_at,
    finished_at, expires_at, created_at, pipeline_version, max_parallel_steps, retry_of_run_id,
    parent_pipeline_run_id, created_by, pipeline_version_id, tags, parent_step_run_id, trace_context,
    pipeline_snapshot_id, expected_completion_at, cache_version, undo_state, failure_reason,
    undo_on_failure, waits_for_undo_of)
SELECT r.id, r.definition_id, r.project_id, r.environment_id, r.state, r.triggered_by, r.payload, r.error, r.started_at,
       r.finished_at, r.deadline_at, r.created_at, r.job_version, COALESCE(r.max_parallel_steps, 0), r.replay_of_run_id,
       r.parent_run_id, r.created_by, r.pipeline_version_id, r.tags, r.pipeline_step_run_id, r.trace_context,
       r.pipeline_snapshot_id, r.expected_completion_at, (extract(epoch FROM r.updated_at) * 1000000)::bigint,
       r.undo_state, r.failure_reason, COALESCE(v.undo_on_failure, false), u.waits_for_undo_of
FROM runs r
LEFT JOIN pipeline_versions v ON v.pipeline_id = r.definition_id AND v.version = r.job_version
LEFT JOIN pipeline_undo_waits u ON u.run_id = r.id
WHERE r.kind = 'pipeline';

ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_failure_reason_check CHECK (((failure_reason IS NULL) OR (failure_reason = ANY (ARRAY['job_error'::text, 'system_error'::text, 'crash'::text, 'non_retryable'::text, 'unreachable'::text, 'code_changed'::text])))) NOT VALID;
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_pkey PRIMARY KEY (id);
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_status_check CHECK ((status = ANY (ARRAY['running'::text, 'paused'::text, 'completed'::text, 'failed'::text, 'timed_out'::text, 'canceled'::text]))) NOT VALID;
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_undo_of_final_run_check CHECK (((undo_state IS NULL) OR (status = ANY (ARRAY['failed'::text, 'timed_out'::text, 'canceled'::text])))) NOT VALID;
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_undo_state_check CHECK (((undo_state IS NULL) OR (undo_state = ANY (ARRAY['running'::text, 'done'::text, 'failed'::text])))) NOT VALID;
CREATE UNIQUE INDEX idx_pipeline_runs_chain_source ON pipeline_runs USING btree (project_id, pipeline_id, ((tags ->> 'source_run_id'::text))) WHERE (triggered_by = ANY (ARRAY['job_completion'::text, 'job_failure'::text]));
CREATE UNIQUE INDEX idx_pipeline_runs_cron_fire_key ON pipeline_runs USING btree (project_id, pipeline_id, ((tags ->> 'cron_fire_key'::text))) WHERE (triggered_by = 'cron'::text);
CREATE INDEX idx_pipeline_runs_environment ON pipeline_runs USING btree (project_id, environment_id, created_at DESC) WHERE (environment_id IS NOT NULL);
CREATE INDEX idx_pipeline_runs_expected_completion ON pipeline_runs USING btree (expected_completion_at) WHERE (status = 'running'::text);
CREATE INDEX idx_pipeline_runs_parent_pipeline_run_id ON pipeline_runs USING btree (parent_pipeline_run_id) WHERE (parent_pipeline_run_id IS NOT NULL);
CREATE INDEX idx_pipeline_runs_parent_step_run_id ON pipeline_runs USING btree (parent_step_run_id);
CREATE INDEX idx_pipeline_runs_pipeline_status_created ON pipeline_runs USING btree (pipeline_id, status, created_at);
CREATE INDEX idx_pipeline_runs_project_created ON pipeline_runs USING btree (project_id, created_at DESC);
CREATE INDEX idx_pipeline_runs_project_status ON pipeline_runs USING btree (project_id, status);
CREATE INDEX idx_pipeline_runs_retry_of_run_id ON pipeline_runs USING btree (retry_of_run_id) WHERE (retry_of_run_id IS NOT NULL);
CREATE INDEX idx_pipeline_runs_status_expires ON pipeline_runs USING btree (status, expires_at) WHERE (expires_at IS NOT NULL);
CREATE INDEX idx_pipeline_runs_status_finished ON pipeline_runs USING btree (status, finished_at) WHERE (finished_at IS NOT NULL);
CREATE INDEX idx_pipeline_runs_tags ON pipeline_runs USING gin (tags);
CREATE INDEX idx_pipeline_runs_waits_for_undo ON pipeline_runs USING btree (project_id, waits_for_undo_of) WHERE ((waits_for_undo_of IS NOT NULL) AND (started_at IS NULL));
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_parent_step_run_id_fkey FOREIGN KEY (parent_step_run_id) REFERENCES pipeline_step_runs(id);
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_pipeline_id_fkey FOREIGN KEY (pipeline_id) REFERENCES pipelines(id);
ALTER TABLE pipeline_runs
    ADD CONSTRAINT pipeline_runs_pipeline_snapshot_id_fkey FOREIGN KEY (pipeline_snapshot_id) REFERENCES pipeline_snapshots(id);
ALTER TABLE pipeline_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE pipeline_runs FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON pipeline_runs USING (((project_id = rls_project_id()) OR rls_platform()));

ALTER TABLE compensation_runs
    DROP CONSTRAINT compensation_runs_pipeline_run_id_fkey,
    ADD CONSTRAINT compensation_runs_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs (id) ON DELETE CASCADE;
ALTER TABLE pipeline_run_labels
    DROP CONSTRAINT pipeline_run_labels_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_run_labels_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs (id) ON DELETE CASCADE;
ALTER TABLE pipeline_step_approvals
    DROP CONSTRAINT pipeline_step_approvals_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_step_approvals_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs (id) ON DELETE CASCADE;
ALTER TABLE pipeline_step_decisions
    DROP CONSTRAINT pipeline_step_decisions_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_step_decisions_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs (id) ON DELETE CASCADE;
ALTER TABLE pipeline_step_runs
    DROP CONSTRAINT pipeline_step_runs_pipeline_run_id_fkey,
    ADD CONSTRAINT pipeline_step_runs_pipeline_run_id_fkey
        FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs (id) ON DELETE CASCADE;
ALTER TABLE webhook_deliveries ADD CONSTRAINT webhook_deliveries_pipeline_run_id_fkey
    FOREIGN KEY (pipeline_run_id) REFERENCES pipeline_runs (id) ON DELETE SET NULL;
DROP INDEX idx_pipeline_step_approvals_run;

-- The references point at the table again, so this takes no row of a step with it.
DROP TABLE pipeline_undo_waits;
DELETE FROM runs WHERE kind = 'pipeline';

CREATE OR REPLACE FUNCTION capture_pipeline_run()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, 'pipeline_run.state_changed', 'pipeline_run', n.id::text,
               jsonb_build_object(
                   'pipeline_run_id', n.id, 'pipeline_id', n.pipeline_id, 'project_id', n.project_id,
                   'state', n.status, 'from', o.status, 'triggered_by', n.triggered_by,
                   'undo_state', n.undo_state, 'failure_reason', n.failure_reason,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status
        UNION ALL
        SELECT n.project_id, 'pipeline_run.undo_changed', 'pipeline_run', n.id::text,
               jsonb_build_object(
                   'pipeline_run_id', n.id, 'pipeline_id', n.pipeline_id, 'project_id', n.project_id,
                   'state', n.status, 'undo_state', n.undo_state, 'failure_reason', n.failure_reason,
                   'triggered_by', n.triggered_by,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.undo_state IS DISTINCT FROM o.undo_state;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id,
               CASE TG_OP WHEN 'INSERT' THEN 'pipeline_run.created' ELSE 'pipeline_run.deleted' END,
               'pipeline_run', n.id::text,
               jsonb_build_object(
                   'pipeline_run_id', n.id, 'pipeline_id', n.pipeline_id, 'project_id', n.project_id,
                   'state', n.status, 'triggered_by', n.triggered_by,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$function$;

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON pipeline_runs FOR EACH ROW EXECUTE FUNCTION bump_cache_version();
CREATE TRIGGER event_capture_delete AFTER DELETE ON pipeline_runs REFERENCING OLD TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION capture_pipeline_run();
CREATE TRIGGER event_capture_insert AFTER INSERT ON pipeline_runs REFERENCING NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION capture_pipeline_run();
CREATE TRIGGER event_capture_update AFTER UPDATE ON pipeline_runs REFERENCING OLD TABLE AS previous NEW TABLE AS changed FOR EACH STATEMENT EXECUTE FUNCTION capture_pipeline_run();

CREATE OR REPLACE FUNCTION capture_pipeline_step_run()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_run.state_changed', 'pipeline_step_run', n.id::text,
               jsonb_build_object(
                   'step_run_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'pipeline_id', w.pipeline_id, 'project_id', w.project_id,
                   'step_ref', n.step_ref, 'state', n.status, 'attempt', n.attempt,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        LEFT JOIN pipeline_runs w ON w.id = n.pipeline_run_id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               CASE TG_OP WHEN 'INSERT' THEN 'pipeline_step_run.created' ELSE 'pipeline_step_run.deleted' END,
               'pipeline_step_run', n.id::text,
               jsonb_build_object(
                   'step_run_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'pipeline_id', w.pipeline_id, 'project_id', w.project_id,
                   'step_ref', n.step_ref, 'state', n.status, 'attempt', n.attempt,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        LEFT JOIN pipeline_runs w ON w.id = n.pipeline_run_id;
    END IF;
    RETURN NULL;
END;
$function$;

CREATE OR REPLACE FUNCTION capture_pipeline_step_approval()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_approval.state_changed', 'pipeline_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'step_run_id', n.pipeline_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        LEFT JOIN pipeline_runs w ON w.id = n.pipeline_run_id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'pipeline_step_approval.created', 'pipeline_step_approval', n.id,
               jsonb_build_object(
                   'approval_id', n.id, 'pipeline_run_id', n.pipeline_run_id,
                   'step_run_id', n.pipeline_step_run_id, 'project_id', w.project_id,
                   'state', n.status, 'requested_at', n.requested_at, 'approved_at', n.approved_at)
        FROM changed n
        LEFT JOIN pipeline_runs w ON w.id = n.pipeline_run_id;
    END IF;
    RETURN NULL;
END;
$function$;
