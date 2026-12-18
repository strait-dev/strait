ALTER TABLE pipeline_step_runs
    DROP CONSTRAINT pipeline_step_runs_one_output_check,
    ADD CONSTRAINT pipeline_step_runs_one_output_check CHECK (output IS NULL OR output_ref IS NULL) NOT VALID;
ALTER TABLE compensation_runs
    DROP CONSTRAINT compensation_runs_one_output_check,
    ADD CONSTRAINT compensation_runs_one_output_check CHECK (output IS NULL OR output_ref IS NULL) NOT VALID;
