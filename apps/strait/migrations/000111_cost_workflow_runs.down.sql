DELETE FROM cost_reservations WHERE job_id IS NULL;
ALTER TABLE cost_reservations DROP CONSTRAINT cost_reservations_workflow_id_fkey;
ALTER TABLE cost_reservations DROP CONSTRAINT cost_reservations_definition_check;
ALTER TABLE cost_reservations DROP COLUMN workflow_id;
ALTER TABLE cost_reservations ALTER COLUMN job_id SET NOT NULL;

DELETE FROM cost_holds WHERE job_id IS NULL;
ALTER TABLE cost_holds DROP CONSTRAINT cost_holds_workflow_id_fkey;
ALTER TABLE cost_holds DROP CONSTRAINT cost_holds_definition_check;
ALTER TABLE cost_holds DROP COLUMN workflow_id;
ALTER TABLE cost_holds ALTER COLUMN job_id SET NOT NULL;
