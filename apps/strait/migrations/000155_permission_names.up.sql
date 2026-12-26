-- The permissions of the v2 API have names of their own for each area. What was stored with the old names gets the new
-- ones, by the same list as domain.RenamePermissions. Where the two do not fit, a holder loses access and gains none.
-- The built-in roles get the permissions of domain.BuiltInRolePermissions.

-- The migration role may be subject to row level security, so it asks for every project's rows.
SELECT set_config('app.platform_scope', 'on', true);

CREATE FUNCTION pg_temp.rename_permissions(held text[]) RETURNS text[]
    LANGUAGE sql IMMUTABLE
    AS $$
    SELECT COALESCE(array_agg(n.name ORDER BY n.place), '{}'::text[])
    FROM (
        SELECT new.name, min(old.place * 100 + new.place) AS place
        FROM unnest(held) WITH ORDINALITY AS old (name, place)
        LEFT JOIN (VALUES
        ('jobs:read', ARRAY['jobs:read', 'schedules:read', 'events:read', 'environments:read',
            'notifications:read', 'log-drains:read', 'workers:read']::text[]),
        ('jobs:write', ARRAY['jobs:write', 'schedules:write', 'events:write', 'environments:write',
            'notifications:write', 'workers:write']::text[]),
        ('jobs:trigger', ARRAY['jobs:trigger', 'events:send']::text[]),
        ('pipelines:read', ARRAY['pipelines:read', 'approvals:read', 'deployments:read']::text[]),
        ('pipelines:write', ARRAY['pipelines:write', 'approvals:decide', 'deployments:write']::text[]),
        ('pipelines:trigger', ARRAY['pipelines:trigger', 'events:send']::text[]),
        ('runs:read', ARRAY['runs:read', 'dead-letters:read']::text[]),
        ('dlq:read', ARRAY['dead-letters:read']::text[]),
        ('dlq:replay', ARRAY['dead-letters:replay']::text[]),
        ('dlq:purge', ARRAY['dead-letters:purge']::text[]),
        ('projects:read', ARRAY['projects:read', 'usage:read']::text[]),
        ('projects:manage', ARRAY['projects:manage', 'usage:write']::text[]),
        ('projects:write', ARRAY[]::text[]),
        ('rbac:manage', ARRAY['rbac:manage', 'audit:read']::text[])
        ) AS renamed (name, names) ON renamed.name = old.name
        CROSS JOIN LATERAL unnest(COALESCE(renamed.names, ARRAY[old.name])) WITH ORDINALITY AS new (name, place)
        GROUP BY new.name
    ) n
$$;

UPDATE project_roles SET permissions = pg_temp.rename_permissions(permissions)
WHERE NOT is_system AND permissions <> pg_temp.rename_permissions(permissions);
UPDATE api_keys SET scopes = pg_temp.rename_permissions(scopes)
WHERE scopes <> pg_temp.rename_permissions(scopes);
UPDATE resource_policies SET actions = pg_temp.rename_permissions(actions)
WHERE actions <> pg_temp.rename_permissions(actions);
UPDATE tag_policies SET actions = pg_temp.rename_permissions(actions)
WHERE actions <> pg_temp.rename_permissions(actions);
-- A code that waits for its approval makes a key with these.
UPDATE cli_device_codes SET scopes = pg_temp.rename_permissions(scopes)
WHERE scopes <> pg_temp.rename_permissions(scopes);

-- A mapping without names gives all that its role has. One whose names all went keeps them: they open nothing.
UPDATE oidc_claim_mappings SET scopes = pg_temp.rename_permissions(scopes)
WHERE scopes <> pg_temp.rename_permissions(scopes) AND pg_temp.rename_permissions(scopes) <> '{}'::text[];

DROP FUNCTION pg_temp.rename_permissions(text[]);

-- The built-in roles of the projects that exist get the permissions the routes ask for. The admin role has the
-- wildcard and stays.
UPDATE project_roles AS role SET permissions = built_in.permissions
FROM (VALUES
    ('operator', ARRAY[
        'jobs:read', 'jobs:write', 'jobs:trigger', 'pipelines:read', 'pipelines:write', 'pipelines:trigger',
        'workflows:read', 'workflows:write', 'workflows:trigger', 'runs:read', 'runs:write',
        'dead-letters:read', 'dead-letters:replay', 'schedules:read', 'schedules:write', 'events:read',
        'events:write', 'events:send', 'approvals:read', 'approvals:decide', 'environments:read',
        'environments:write', 'secrets:read', 'deployments:read', 'deployments:write', 'notifications:read',
        'notifications:write', 'log-drains:read', 'workers:read', 'workers:write', 'usage:read', 'stats:read',
        'projects:read'
    ]::text[]),
    ('viewer', ARRAY[
        'jobs:read', 'pipelines:read', 'workflows:read', 'runs:read', 'dead-letters:read', 'schedules:read',
        'events:read', 'approvals:read', 'environments:read', 'deployments:read', 'notifications:read',
        'log-drains:read', 'workers:read', 'usage:read', 'stats:read', 'projects:read'
    ]::text[]),
    ('triggerer', ARRAY[
        'jobs:read', 'jobs:trigger', 'pipelines:read', 'pipelines:trigger', 'workflows:read',
        'workflows:trigger', 'runs:read', 'dead-letters:read', 'schedules:read', 'events:read', 'events:send',
        'approvals:read', 'environments:read', 'deployments:read', 'notifications:read', 'log-drains:read',
        'workers:read', 'usage:read', 'projects:read'
    ]::text[])
) AS built_in (name, permissions)
WHERE role.is_system AND role.name = built_in.name AND role.permissions <> built_in.permissions;
