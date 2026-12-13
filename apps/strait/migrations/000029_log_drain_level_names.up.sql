-- A level filter holds the names the API accepts: debug, info, warn and error.
-- A filter written before the API checked them takes the name for a known
-- spelling. A name Strait does not know stays as it is: dropping it could empty
-- the filter, which would send the drain every level. Each such drain is
-- reported here, and again by the worker that serves it.

-- An empty project id lets a migration role that row level security applies to
-- see every project's drains.
SELECT set_config('app.current_project_id', '', true);

UPDATE log_drains d
SET level_filter = normalized.names
FROM (
    SELECT source.id, ARRAY(
        SELECT mapped.name
        FROM (
            SELECT CASE
                       WHEN lower(given.name) IN ('debug', 'info', 'warn', 'error') THEN lower(given.name)
                       WHEN lower(given.name) = 'warning' THEN 'warn'
                       WHEN lower(given.name) = 'err' THEN 'error'
                       WHEN lower(given.name) IN ('information', 'informational') THEN 'info'
                       ELSE given.name
                   END AS name,
                   given.position
            FROM unnest(source.level_filter) WITH ORDINALITY AS given(name, position)
        ) mapped
        GROUP BY mapped.name
        ORDER BY min(mapped.position)
    ) AS names
    FROM log_drains source
    WHERE source.level_filter <> '{}'
) normalized
WHERE d.id = normalized.id AND d.level_filter IS DISTINCT FROM normalized.names;

DO $$
DECLARE
    stale record;
BEGIN
    FOR stale IN
        SELECT id, project_id, level_filter FROM log_drains
        WHERE NOT level_filter <@ ARRAY['debug', 'info', 'warn', 'error']
    LOOP
        RAISE WARNING 'log drain % of project % has unknown names in level_filter %',
            stale.id, stale.project_id, stale.level_filter;
    END LOOP;
END
$$;
