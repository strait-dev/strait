-- workflow_branch_lost is read by the save of steps in the statement that waits for the attempt of the run, and the
-- save that decides a race holds that attempt until it commits. A STABLE plpgsql function reads the snapshot of
-- the statement that calls it, taken before that wait, so a wait saved behind the decision of its race was written
-- waiting under a branch that had lost. VOLATILE, its query takes a snapshot of its own when it runs, after the
-- lock, as workflow_journal_counts does (specs/workflowselect, rule 3; specs/groupcommit, rule 3).
ALTER FUNCTION workflow_branch_lost(uuid, text) VOLATILE;
