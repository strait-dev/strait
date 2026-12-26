ALTER TABLE compensation_runs
    DROP CONSTRAINT compensation_runs_one_output_check,
    DROP COLUMN output_ref,
    DROP COLUMN original_output_ref;

ALTER TABLE pipeline_step_runs
    DROP CONSTRAINT pipeline_step_runs_one_output_check,
    DROP COLUMN output_ref;
