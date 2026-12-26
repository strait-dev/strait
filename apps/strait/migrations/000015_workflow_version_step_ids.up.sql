-- A version records the id of each of its steps, so reading a version needs no
-- live step row. Editing a workflow replaces those rows, so a step run names its
-- step without a foreign key to them.
ALTER TABLE workflow_version_steps ADD COLUMN workflow_step_id uuid;

UPDATE workflow_version_steps wvs
SET workflow_step_id = ws.id
FROM workflow_versions wv, workflow_steps ws
WHERE wv.id = wvs.workflow_version_id
  AND ws.workflow_id = wv.workflow_id
  AND ws.step_ref = wvs.step_ref;

UPDATE workflow_version_steps SET workflow_step_id = gen_random_uuid() WHERE workflow_step_id IS NULL;

ALTER TABLE workflow_version_steps ALTER COLUMN workflow_step_id SET DEFAULT gen_random_uuid();

ALTER TABLE workflow_step_runs DROP CONSTRAINT workflow_step_runs_workflow_step_id_fkey;
