-- The graph of steps built as config is a pipeline. "workflow" is the word for code-first workflows,
-- whose tables take the names this migration frees.

-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_dead_letters RENAME TO pipeline_dead_letters;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_policies RENAME TO pipeline_policies;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_run_labels RENAME TO pipeline_run_labels;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_runs RENAME TO pipeline_runs;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_simulations RENAME TO pipeline_simulations;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_snapshots RENAME TO pipeline_snapshots;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_step_approvals RENAME TO pipeline_step_approvals;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_step_decisions RENAME TO pipeline_step_decisions;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_step_runs RENAME TO pipeline_step_runs;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_steps RENAME TO pipeline_steps;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_version_steps RENAME TO pipeline_version_steps;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflow_versions RENAME TO pipeline_versions;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE workflows RENAME TO pipelines;

-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE canary_deployments RENAME COLUMN workflow_id TO pipeline_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE compensation_runs RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE event_triggers RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE event_triggers RENAME COLUMN workflow_step_run_id TO pipeline_step_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE job_versions RENAME COLUMN on_complete_trigger_workflow TO on_complete_trigger_pipeline;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE job_versions RENAME COLUMN on_failure_trigger_workflow TO on_failure_trigger_pipeline;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE jobs RENAME COLUMN on_complete_trigger_workflow TO on_complete_trigger_pipeline;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE jobs RENAME COLUMN on_failure_trigger_workflow TO on_failure_trigger_pipeline;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE runs RENAME COLUMN workflow_step_run_id TO pipeline_step_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE webhook_deliveries RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_dead_letters RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_run_labels RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_runs RENAME COLUMN workflow_id TO pipeline_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_runs RENAME COLUMN workflow_version TO pipeline_version;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_runs RENAME COLUMN parent_workflow_run_id TO parent_pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_runs RENAME COLUMN workflow_version_id TO pipeline_version_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_runs RENAME COLUMN workflow_snapshot_id TO pipeline_snapshot_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_simulations RENAME COLUMN workflow_id TO pipeline_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_snapshots RENAME COLUMN workflow_id TO pipeline_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_step_approvals RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_step_approvals RENAME COLUMN workflow_step_run_id TO pipeline_step_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_step_decisions RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_step_runs RENAME COLUMN workflow_run_id TO pipeline_run_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_step_runs RENAME COLUMN workflow_step_id TO pipeline_step_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_steps RENAME COLUMN workflow_id TO pipeline_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_steps RENAME COLUMN sub_workflow_id TO sub_pipeline_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_version_steps RENAME COLUMN workflow_version_id TO pipeline_version_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_version_steps RENAME COLUMN sub_workflow_id TO sub_pipeline_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_version_steps RENAME COLUMN workflow_step_id TO pipeline_step_id;
-- safety-ok: v2 has no deployed database, so no running process uses the old name
ALTER TABLE pipeline_versions RENAME COLUMN workflow_id TO pipeline_id;

ALTER TABLE canary_deployments RENAME CONSTRAINT canary_deployments_workflow_id_fkey TO canary_deployments_pipeline_id_fkey;
ALTER TABLE compensation_runs RENAME CONSTRAINT compensation_runs_workflow_run_id_fkey TO compensation_runs_pipeline_run_id_fkey;
ALTER TABLE webhook_deliveries RENAME CONSTRAINT webhook_deliveries_workflow_run_id_fkey TO webhook_deliveries_pipeline_run_id_fkey;
ALTER TABLE pipeline_dead_letters RENAME CONSTRAINT workflow_dead_letters_pkey TO pipeline_dead_letters_pkey;
ALTER TABLE pipeline_dead_letters RENAME CONSTRAINT workflow_dead_letters_subject_key TO pipeline_dead_letters_subject_key;
ALTER TABLE pipeline_policies RENAME CONSTRAINT workflow_policies_pkey TO pipeline_policies_pkey;
ALTER TABLE pipeline_policies RENAME CONSTRAINT workflow_policies_project_id_key TO pipeline_policies_project_id_key;
ALTER TABLE pipeline_run_labels RENAME CONSTRAINT workflow_run_labels_pkey TO pipeline_run_labels_pkey;
ALTER TABLE pipeline_run_labels RENAME CONSTRAINT workflow_run_labels_workflow_run_id_fkey TO pipeline_run_labels_pipeline_run_id_fkey;
ALTER TABLE pipeline_runs RENAME CONSTRAINT workflow_runs_cache_version_nn TO pipeline_runs_cache_version_nn;
ALTER TABLE pipeline_runs RENAME CONSTRAINT workflow_runs_parent_step_run_id_fkey TO pipeline_runs_parent_step_run_id_fkey;
ALTER TABLE pipeline_runs RENAME CONSTRAINT workflow_runs_pkey TO pipeline_runs_pkey;
ALTER TABLE pipeline_runs RENAME CONSTRAINT workflow_runs_workflow_id_fkey TO pipeline_runs_pipeline_id_fkey;
ALTER TABLE pipeline_runs RENAME CONSTRAINT workflow_runs_workflow_snapshot_id_fkey TO pipeline_runs_pipeline_snapshot_id_fkey;
ALTER TABLE pipeline_simulations RENAME CONSTRAINT workflow_simulations_pkey TO pipeline_simulations_pkey;
ALTER TABLE pipeline_simulations RENAME CONSTRAINT workflow_simulations_workflow_id_fkey TO pipeline_simulations_pipeline_id_fkey;
ALTER TABLE pipeline_snapshots RENAME CONSTRAINT workflow_snapshots_pkey TO pipeline_snapshots_pkey;
ALTER TABLE pipeline_snapshots RENAME CONSTRAINT workflow_snapshots_workflow_id_fkey TO pipeline_snapshots_pipeline_id_fkey;
ALTER TABLE pipeline_step_approvals RENAME CONSTRAINT workflow_step_approvals_pkey TO pipeline_step_approvals_pkey;
ALTER TABLE pipeline_step_approvals RENAME CONSTRAINT workflow_step_approvals_workflow_run_id_fkey TO pipeline_step_approvals_pipeline_run_id_fkey;
ALTER TABLE pipeline_step_approvals RENAME CONSTRAINT workflow_step_approvals_workflow_step_run_id_fkey TO pipeline_step_approvals_pipeline_step_run_id_fkey;
ALTER TABLE pipeline_step_approvals RENAME CONSTRAINT workflow_step_approvals_workflow_step_run_id_key TO pipeline_step_approvals_pipeline_step_run_id_key;
ALTER TABLE pipeline_step_decisions RENAME CONSTRAINT workflow_step_decisions_pkey TO pipeline_step_decisions_pkey;
ALTER TABLE pipeline_step_decisions RENAME CONSTRAINT workflow_step_decisions_step_run_id_fkey TO pipeline_step_decisions_step_run_id_fkey;
ALTER TABLE pipeline_step_decisions RENAME CONSTRAINT workflow_step_decisions_workflow_run_id_fkey TO pipeline_step_decisions_pipeline_run_id_fkey;
ALTER TABLE pipeline_step_runs RENAME CONSTRAINT workflow_step_runs_cache_version_nn TO pipeline_step_runs_cache_version_nn;
ALTER TABLE pipeline_step_runs RENAME CONSTRAINT workflow_step_runs_pkey TO pipeline_step_runs_pkey;
ALTER TABLE pipeline_step_runs RENAME CONSTRAINT workflow_step_runs_workflow_run_id_fkey TO pipeline_step_runs_pipeline_run_id_fkey;
ALTER TABLE pipeline_step_runs RENAME CONSTRAINT workflow_step_runs_workflow_run_id_step_ref_key TO pipeline_step_runs_pipeline_run_id_step_ref_key;
ALTER TABLE pipeline_steps RENAME CONSTRAINT workflow_steps_compensation_job_id_fkey TO pipeline_steps_compensation_job_id_fkey;
ALTER TABLE pipeline_steps RENAME CONSTRAINT workflow_steps_job_id_fkey TO pipeline_steps_job_id_fkey;
ALTER TABLE pipeline_steps RENAME CONSTRAINT workflow_steps_pkey TO pipeline_steps_pkey;
ALTER TABLE pipeline_steps RENAME CONSTRAINT workflow_steps_workflow_id_fkey TO pipeline_steps_pipeline_id_fkey;
ALTER TABLE pipeline_steps RENAME CONSTRAINT workflow_steps_workflow_id_step_ref_key TO pipeline_steps_pipeline_id_step_ref_key;
ALTER TABLE pipeline_version_steps RENAME CONSTRAINT workflow_version_steps_compensation_job_id_fkey TO pipeline_version_steps_compensation_job_id_fkey;
ALTER TABLE pipeline_version_steps RENAME CONSTRAINT workflow_version_steps_job_id_fkey TO pipeline_version_steps_job_id_fkey;
ALTER TABLE pipeline_version_steps RENAME CONSTRAINT workflow_version_steps_pkey TO pipeline_version_steps_pkey;
ALTER TABLE pipeline_version_steps RENAME CONSTRAINT workflow_version_steps_workflow_version_id_fkey TO pipeline_version_steps_pipeline_version_id_fkey;
ALTER TABLE pipeline_version_steps RENAME CONSTRAINT workflow_version_steps_workflow_version_id_step_ref_key TO pipeline_version_steps_pipeline_version_id_step_ref_key;
ALTER TABLE pipeline_versions RENAME CONSTRAINT workflow_versions_pkey TO pipeline_versions_pkey;
ALTER TABLE pipeline_versions RENAME CONSTRAINT workflow_versions_workflow_id_fkey TO pipeline_versions_pipeline_id_fkey;
ALTER TABLE pipeline_versions RENAME CONSTRAINT workflow_versions_workflow_id_version_key TO pipeline_versions_pipeline_id_version_key;
ALTER TABLE pipelines RENAME CONSTRAINT workflows_environment_fkey TO pipelines_environment_fkey;
ALTER TABLE pipelines RENAME CONSTRAINT workflows_pkey TO pipelines_pkey;
ALTER TABLE pipelines RENAME CONSTRAINT workflows_project_id_slug_key TO pipelines_project_id_slug_key;

-- Postgres named each NOT NULL constraint after its table and column.
DO $$
DECLARE
    c record;
BEGIN
    FOR c IN
        SELECT conrelid::regclass AS tbl, conname FROM pg_constraint
        WHERE contype = 'n' AND connamespace = 'public'::regnamespace AND conname LIKE '%workflow%'
        ORDER BY conrelid::regclass::text, conname
    LOOP
        EXECUTE format('ALTER TABLE %s RENAME CONSTRAINT %I TO %I', c.tbl, c.conname, replace(c.conname, 'workflow', 'pipeline'));
    END LOOP;
END;
$$;

ALTER INDEX idx_canary_deployments_active_workflow RENAME TO idx_canary_deployments_active_pipeline;
ALTER INDEX idx_canary_deployments_workflow_latest RENAME TO idx_canary_deployments_pipeline_latest;
ALTER INDEX idx_compensation_runs_workflow_run RENAME TO idx_compensation_runs_pipeline_run;
ALTER INDEX idx_event_triggers_workflow_run RENAME TO idx_event_triggers_pipeline_run;
ALTER INDEX idx_workflow_dead_letters_project RENAME TO idx_pipeline_dead_letters_project;
ALTER INDEX idx_workflow_run_labels_key_value RENAME TO idx_pipeline_run_labels_key_value;
ALTER INDEX idx_workflow_runs_chain_source RENAME TO idx_pipeline_runs_chain_source;
ALTER INDEX idx_workflow_runs_cron_fire_key RENAME TO idx_pipeline_runs_cron_fire_key;
ALTER INDEX idx_workflow_runs_environment RENAME TO idx_pipeline_runs_environment;
ALTER INDEX idx_workflow_runs_expected_completion RENAME TO idx_pipeline_runs_expected_completion;
ALTER INDEX idx_workflow_runs_parent_step_run_id RENAME TO idx_pipeline_runs_parent_step_run_id;
ALTER INDEX idx_workflow_runs_parent_workflow_run_id RENAME TO idx_pipeline_runs_parent_pipeline_run_id;
ALTER INDEX idx_workflow_runs_project_created RENAME TO idx_pipeline_runs_project_created;
ALTER INDEX idx_workflow_runs_project_status RENAME TO idx_pipeline_runs_project_status;
ALTER INDEX idx_workflow_runs_retry_of_run_id RENAME TO idx_pipeline_runs_retry_of_run_id;
ALTER INDEX idx_workflow_runs_status_expires RENAME TO idx_pipeline_runs_status_expires;
ALTER INDEX idx_workflow_runs_status_finished RENAME TO idx_pipeline_runs_status_finished;
ALTER INDEX idx_workflow_runs_tags RENAME TO idx_pipeline_runs_tags;
ALTER INDEX idx_workflow_runs_workflow_status_created RENAME TO idx_pipeline_runs_pipeline_status_created;
ALTER INDEX idx_workflow_simulations_user RENAME TO idx_pipeline_simulations_user;
ALTER INDEX idx_workflow_snapshots_wf_version_definition RENAME TO idx_pipeline_snapshots_wf_version_definition;
ALTER INDEX idx_workflow_snapshots_workflow_id RENAME TO idx_pipeline_snapshots_pipeline_id;
ALTER INDEX idx_workflow_step_approvals_status_expires RENAME TO idx_pipeline_step_approvals_status_expires;
ALTER INDEX idx_workflow_step_decisions_run_created RENAME TO idx_pipeline_step_decisions_run_created;
ALTER INDEX idx_workflow_step_decisions_step RENAME TO idx_pipeline_step_decisions_step;
ALTER INDEX idx_workflow_step_runs_workflow_step_id RENAME TO idx_pipeline_step_runs_pipeline_step_id;
ALTER INDEX idx_workflow_steps_job_id RENAME TO idx_pipeline_steps_job_id;
ALTER INDEX idx_workflow_steps_workflow_id RENAME TO idx_pipeline_steps_pipeline_id;
ALTER INDEX idx_workflow_version_steps_version_id RENAME TO idx_pipeline_version_steps_version_id;
ALTER INDEX idx_workflow_versions_workflow_id RENAME TO idx_pipeline_versions_pipeline_id;
ALTER INDEX idx_workflows_enabled_cron RENAME TO idx_pipelines_enabled_cron;
ALTER INDEX idx_workflows_project_id RENAME TO idx_pipelines_project_id;
ALTER INDEX idx_workflows_tags RENAME TO idx_pipelines_tags;
ALTER INDEX idx_workflows_version_id RENAME TO idx_pipelines_version_id;

ALTER TRIGGER workflows_arm_schedule_delete ON pipelines RENAME TO pipelines_arm_schedule_delete;
ALTER TRIGGER workflows_arm_schedule_insert ON pipelines RENAME TO pipelines_arm_schedule_insert;
ALTER TRIGGER workflows_arm_schedule_update ON pipelines RENAME TO pipelines_arm_schedule_update;

ALTER FUNCTION arm_workflow_schedule() RENAME TO arm_pipeline_schedule;
ALTER FUNCTION capture_workflow_run() RENAME TO capture_pipeline_run;
ALTER FUNCTION capture_workflow_step_approval() RENAME TO capture_pipeline_step_approval;
ALTER FUNCTION capture_workflow_step_run() RENAME TO capture_pipeline_step_run;

CREATE OR REPLACE FUNCTION arm_pipeline_schedule()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP <> 'DELETE' AND NEW.enabled AND COALESCE(NEW.cron, '') <> '' THEN
        INSERT INTO schedules (target_kind, target_id, project_id, environment_id, next_fire_at)
        VALUES ('pipeline', NEW.id, NEW.project_id, NEW.environment_id, now())
        ON CONFLICT (target_kind, target_id) DO UPDATE
        SET project_id = EXCLUDED.project_id, environment_id = EXCLUDED.environment_id,
            next_fire_at = EXCLUDED.next_fire_at, pending_since = NULL, attempts = 0;
    ELSIF TG_OP <> 'INSERT' THEN
        DELETE FROM schedules WHERE target_kind = 'pipeline' AND target_id = OLD.id;
    END IF;
    RETURN NULL;
END;
$function$;

CREATE OR REPLACE FUNCTION capture_event_trigger()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.environment_id, 'event_trigger.state_changed', 'event_trigger', n.id,
               jsonb_build_object(
                   'event_trigger_id', n.id, 'project_id', n.project_id, 'source_type', n.source_type,
                   'pipeline_run_id', n.pipeline_run_id, 'job_run_id', n.job_run_id,
                   'state', n.status, 'created_at', n.created_at, 'received_at', n.received_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.environment_id,
               CASE TG_OP WHEN 'INSERT' THEN 'event_trigger.created' ELSE 'event_trigger.deleted' END,
               'event_trigger', n.id,
               jsonb_build_object(
                   'event_trigger_id', n.id, 'project_id', n.project_id, 'source_type', n.source_type,
                   'pipeline_run_id', n.pipeline_run_id, 'job_run_id', n.job_run_id,
                   'state', n.status, 'created_at', n.created_at, 'received_at', n.received_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$function$;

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
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status;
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

ALTER TABLE schedules DROP CONSTRAINT schedules_target_kind_check;
UPDATE schedules SET target_kind = 'pipeline' WHERE target_kind = 'workflow';
-- safety-ok: the table has one small row for each schedule or key, and no deployed database has any
ALTER TABLE schedules ADD CONSTRAINT schedules_target_kind_check CHECK (target_kind IN ('job', 'pipeline'));
ALTER TABLE trigger_keys DROP CONSTRAINT trigger_keys_scope_kind_check;
UPDATE trigger_keys SET scope_kind = 'pipeline' WHERE scope_kind = 'workflow';
-- safety-ok: the table has one small row for each schedule or key, and no deployed database has any
ALTER TABLE trigger_keys ADD CONSTRAINT trigger_keys_scope_kind_check CHECK (scope_kind IN ('job', 'pipeline'));

ALTER TABLE pipeline_steps ALTER COLUMN on_failure SET DEFAULT 'fail_pipeline'::text;
ALTER TABLE pipeline_version_steps ALTER COLUMN on_failure SET DEFAULT 'fail_pipeline'::text;
