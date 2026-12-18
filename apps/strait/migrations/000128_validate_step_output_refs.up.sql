-- 000127 added the checks NOT VALID, so that they read no row while they held the lock that stops every statement on
-- the tables. Validating lets rows be read and written as always.
ALTER TABLE pipeline_step_runs VALIDATE CONSTRAINT pipeline_step_runs_one_output_check;
ALTER TABLE compensation_runs VALIDATE CONSTRAINT compensation_runs_one_output_check;
