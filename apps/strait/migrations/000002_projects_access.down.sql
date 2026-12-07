-- Reverses 000002_projects_access.up.sql.
DROP TABLE IF EXISTS
    tag_policies,
    resource_policies,
    projects,
    project_roles,
    project_rate_limits,
    project_settings,
    project_member_roles,
    org_members,
    org_former_members,
    revoked_sessions,
    oidc_claim_mappings,
    organizations,
    known_actors,
    secrets,
    connections,
    environments,
    cli_device_codes,
    api_keys;
DROP FUNCTION IF EXISTS bump_cache_version();
DROP FUNCTION IF EXISTS org_id_of(text);
DROP FUNCTION IF EXISTS org_ref_of(uuid);
