ALTER TABLE runs
    DROP CONSTRAINT runs_one_payload_check,
    DROP CONSTRAINT runs_one_result_check,
    ADD CONSTRAINT runs_one_payload_check CHECK (payload IS NULL OR payload_ref IS NULL) NOT VALID,
    ADD CONSTRAINT runs_one_result_check CHECK (result IS NULL OR result_ref IS NULL) NOT VALID;
