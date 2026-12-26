-- Reverses 000005_pipelines.up.sql.
ALTER TABLE canary_deployments DROP CONSTRAINT IF EXISTS canary_deployments_workflow_id_fkey;
DROP TABLE IF EXISTS
    workflows,
    workflow_versions,
    workflow_version_steps,
    workflow_steps,
    workflow_step_runs,
    workflow_step_decisions,
    workflow_step_approvals,
    workflow_snapshots,
    workflow_simulations,
    workflow_runs,
    workflow_run_labels,
    workflow_progression_events,
    workflow_progression_event_processed,
    workflow_progression_event_claims,
    workflow_policies,
    compensation_runs;
