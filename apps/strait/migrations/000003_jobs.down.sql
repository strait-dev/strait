-- Reverses 000003_jobs.up.sql.
ALTER TABLE IF EXISTS secrets DROP CONSTRAINT IF EXISTS secrets_job_id_fkey;
DROP TABLE IF EXISTS
    jobs,
    job_versions,
    job_memory,
    job_groups,
    job_dependencies,
    endpoint_circuit_state,
    deployment_versions,
    canary_deployments;
DROP FUNCTION IF EXISTS keep_archived_environment_job_paused() CASCADE;
