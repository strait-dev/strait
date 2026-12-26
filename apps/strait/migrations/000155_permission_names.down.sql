-- The old names. No holder gets more than it had: a name that the old API does not know goes, and the read of dead
-- letters goes back only to a holder that did not get it with runs:read, which lists dead letters too.
SELECT set_config('app.platform_scope', 'on', true);

CREATE FUNCTION pg_temp.old_permissions(held text[]) RETURNS text[]
    LANGUAGE sql IMMUTABLE
    AS $$
    SELECT COALESCE(array_agg(replace(h.name, 'dead-letters:', 'dlq:') ORDER BY h.place), '{}'::text[])
    FROM unnest(held) WITH ORDINALITY AS h (name, place)
    WHERE h.name <> ALL (ARRAY[
        'schedules:read', 'events:read', 'environments:read', 'notifications:read', 'log-drains:read', 'workers:read',
        'schedules:write', 'events:write', 'environments:write', 'notifications:write', 'workers:write', 'events:send',
        'approvals:read', 'deployments:read', 'approvals:decide', 'deployments:write', 'usage:read', 'usage:write',
        'audit:read', 'log-drains:write'
    ]) AND NOT (h.name = 'dead-letters:read' AND 'runs:read' = ANY (held))
$$;

UPDATE project_roles SET permissions = pg_temp.old_permissions(permissions)
WHERE NOT is_system AND permissions <> pg_temp.old_permissions(permissions);
UPDATE api_keys SET scopes = pg_temp.old_permissions(scopes) WHERE scopes <> pg_temp.old_permissions(scopes);
UPDATE resource_policies SET actions = pg_temp.old_permissions(actions) WHERE actions <> pg_temp.old_permissions(actions);
UPDATE tag_policies SET actions = pg_temp.old_permissions(actions) WHERE actions <> pg_temp.old_permissions(actions);
UPDATE cli_device_codes SET scopes = pg_temp.old_permissions(scopes) WHERE scopes <> pg_temp.old_permissions(scopes);
-- A mapping without names gives all that its role has, so one whose names all go keeps them.
UPDATE oidc_claim_mappings SET scopes = pg_temp.old_permissions(scopes)
WHERE scopes <> pg_temp.old_permissions(scopes) AND pg_temp.old_permissions(scopes) <> '{}'::text[];

DROP FUNCTION pg_temp.old_permissions(text[]);

-- The built-in roles get their old permissions back.
UPDATE project_roles AS role SET permissions = built_in.permissions
FROM (VALUES
    ('operator', ARRAY[
        'jobs:read', 'jobs:write', 'jobs:trigger', 'runs:read', 'runs:write', 'pipelines:read',
        'pipelines:write', 'pipelines:trigger', 'workflows:read', 'workflows:write', 'workflows:trigger',
        'secrets:read', 'stats:read', 'projects:read', 'projects:write', 'dlq:read', 'dlq:replay'
    ]::text[]),
    ('viewer', ARRAY[
        'jobs:read', 'runs:read', 'pipelines:read', 'workflows:read', 'stats:read', 'projects:read', 'dlq:read'
    ]::text[]),
    ('triggerer', ARRAY[
        'jobs:read', 'jobs:trigger', 'runs:read', 'pipelines:read', 'pipelines:trigger', 'workflows:read',
        'workflows:trigger', 'projects:read'
    ]::text[])
) AS built_in (name, permissions)
WHERE role.is_system AND role.name = built_in.name AND role.permissions <> built_in.permissions;
