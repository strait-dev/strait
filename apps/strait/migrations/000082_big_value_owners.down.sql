ALTER TABLE runs
    DROP CONSTRAINT runs_one_result_check,
    DROP CONSTRAINT runs_one_payload_check,
    DROP COLUMN result_ref,
    DROP COLUMN payload_ref;
ALTER TABLE big_values DROP COLUMN upload_ends_at;
DROP TABLE IF EXISTS big_value_refs;
