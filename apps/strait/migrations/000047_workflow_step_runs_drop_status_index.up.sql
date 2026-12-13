-- Every status filter on step runs names the workflow run, whose step runs the unique key on
-- (workflow_run_id, step_ref) already finds in one range, and a run has a handful of them. The
-- index on (workflow_run_id, status) only made each step transition write an entry in every index
-- of the table, because a changed status in an index rules out a HOT update. A step run now finishes
-- in place, and the start of a step, which sets job_run_id, is the one transition that is not.
DROP INDEX CONCURRENTLY IF EXISTS idx_step_runs_workflow_run_status;
