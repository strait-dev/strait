-- Reverses 000009_insights_bundles_misc.up.sql.
DROP TABLE IF EXISTS
    schema_version,
    query_plan_baselines,
    job_stats_hourly,
    job_slos,
    job_slo_evaluations,
    endpoint_health_scores,
    cache_namespace_versions;
