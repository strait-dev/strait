-- Reverses 000002_projects_access.up.sql.
DROP TABLE IF EXISTS
    tag_policies,
    resource_policies,
    projects,
    project_roles,
    project_rate_limits,
    project_quotas,
    project_member_roles,
    known_actors,
    environments,
    cli_device_codes,
    api_keys;
DROP FUNCTION IF EXISTS bump_cache_version();
