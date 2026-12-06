-- Reverses 000003_jobs.up.sql.
DROP TABLE IF EXISTS
    jobs,
    job_versions,
    job_secrets,
    job_memory,
    job_groups,
    job_dependencies,
    endpoint_circuit_state,
    deployment_versions,
    canary_deployments;
DROP FUNCTION IF EXISTS trg_jobs_fanout_to_queue();
DROP FUNCTION IF EXISTS fanout_job_config_to_runs();
