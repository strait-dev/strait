-- Validation fails, and nothing changes, when a step run names a step that a
-- later edit replaced: going back would mean deleting that run's history.
ALTER TABLE workflow_step_runs
    ADD CONSTRAINT workflow_step_runs_workflow_step_id_fkey FOREIGN KEY (workflow_step_id) REFERENCES workflow_steps(id) NOT VALID;
ALTER TABLE workflow_step_runs VALIDATE CONSTRAINT workflow_step_runs_workflow_step_id_fkey;

ALTER TABLE workflow_version_steps DROP COLUMN workflow_step_id;
