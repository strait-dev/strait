-- Cost budgets of workflow runs: a claim of a workflow run reserves against the budgets of its project and
-- organization, and a held one keeps an open hold, as a job run does. A reservation or a hold names the run's
-- definition: its job, or its workflow. Exactly one of the two is set, so a row still names one definition;
-- job budgets match job_id only, and a workflow has none. The workflow goes with its rows, as a deleted run
-- takes its rows and a deleted job its budgets. A workflow is deleted rarely and these tables hold only live
-- claims, so the keys have no index, as job_id has none. The checks and keys are added NOT VALID and validated
-- by 999001.
ALTER TABLE cost_reservations ADD COLUMN workflow_id uuid;
ALTER TABLE cost_reservations ALTER COLUMN job_id DROP NOT NULL;
ALTER TABLE cost_reservations ADD CONSTRAINT cost_reservations_definition_check
    CHECK (num_nonnulls(job_id, workflow_id) = 1) NOT VALID;
ALTER TABLE cost_reservations ADD CONSTRAINT cost_reservations_workflow_id_fkey
    FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE NOT VALID;

ALTER TABLE cost_holds ADD COLUMN workflow_id uuid;
ALTER TABLE cost_holds ALTER COLUMN job_id DROP NOT NULL;
ALTER TABLE cost_holds ADD CONSTRAINT cost_holds_definition_check
    CHECK (num_nonnulls(job_id, workflow_id) = 1) NOT VALID;
ALTER TABLE cost_holds ADD CONSTRAINT cost_holds_workflow_id_fkey
    FOREIGN KEY (workflow_id) REFERENCES workflows(id) ON DELETE CASCADE NOT VALID;

