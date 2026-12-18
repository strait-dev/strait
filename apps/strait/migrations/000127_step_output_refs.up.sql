-- The output of a pipeline step that is kept in object storage: its key, size and hash. The column of the
-- value itself is then NULL. An undo step has one for the output it was made to take back, which is left
-- out of its input, and one for the result of its own job.
ALTER TABLE pipeline_step_runs ADD COLUMN output_ref jsonb;

ALTER TABLE compensation_runs
    ADD COLUMN original_output_ref jsonb,
    ADD COLUMN output_ref jsonb;

ALTER TABLE pipeline_step_runs ADD CONSTRAINT pipeline_step_runs_one_output_check CHECK (output IS NULL OR output_ref IS NULL) NOT VALID;
ALTER TABLE compensation_runs ADD CONSTRAINT compensation_runs_one_output_check CHECK (output IS NULL OR output_ref IS NULL) NOT VALID;
