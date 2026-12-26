-- One job after another is a pipeline of two steps, so a job names nothing to start at its end and the
-- end of a run records no chain.

-- safety-ok: no deployed database has a job chain
DROP TABLE run_chains;

-- safety-ok: no deployed database has a v2 job, and no process of this release reads the columns
ALTER TABLE jobs
    DROP COLUMN on_complete_trigger_job,
    DROP COLUMN on_complete_trigger_pipeline,
    DROP COLUMN on_complete_payload_mapping,
    DROP COLUMN on_failure_trigger_job,
    DROP COLUMN on_failure_trigger_pipeline,
    DROP COLUMN on_failure_payload_mapping;

-- safety-ok: no deployed database has a v2 job, and no process of this release reads the columns
ALTER TABLE job_versions
    DROP COLUMN on_complete_trigger_job,
    DROP COLUMN on_complete_trigger_pipeline,
    DROP COLUMN on_complete_payload_mapping,
    DROP COLUMN on_failure_trigger_job,
    DROP COLUMN on_failure_trigger_pipeline,
    DROP COLUMN on_failure_payload_mapping;
