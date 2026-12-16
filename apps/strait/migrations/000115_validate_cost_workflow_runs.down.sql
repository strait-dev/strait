ALTER TABLE cost_holds
    DROP CONSTRAINT cost_holds_definition_check,
    DROP CONSTRAINT cost_holds_workflow_id_fkey,
    ADD CONSTRAINT cost_holds_definition_check CHECK (num_nonnulls(job_id, workflow_id) = 1) NOT VALID,
    ADD CONSTRAINT cost_holds_workflow_id_fkey
        FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE NOT VALID;
ALTER TABLE cost_reservations
    DROP CONSTRAINT cost_reservations_definition_check,
    DROP CONSTRAINT cost_reservations_workflow_id_fkey,
    ADD CONSTRAINT cost_reservations_definition_check CHECK (num_nonnulls(job_id, workflow_id) = 1) NOT VALID,
    ADD CONSTRAINT cost_reservations_workflow_id_fkey
        FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE NOT VALID;
