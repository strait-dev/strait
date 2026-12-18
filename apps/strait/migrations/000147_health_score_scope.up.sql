-- A health score belongs to one project and, for a job of an environment, to that environment. Both are
-- computed from the key (dispatch.EndpointKey), so no writer can leave them out or set another project, and an
-- engine of the release before keeps writing. A key of any other form has no project, and the row is refused:
-- the URL itself, which can hold a secret, is never stored.
DELETE FROM endpoint_health_scores
WHERE endpoint_url !~ '^project:[0-9a-f-]{36}(:environment:[0-9a-f-]{36})?:endpoint:[0-9a-f]{64}$';

-- safety-ok: one row for each endpoint of a project, so the rewrite is short, and a dispatch that waits for it reads the same score after
ALTER TABLE endpoint_health_scores
    ADD COLUMN project_id uuid GENERATED ALWAYS AS (
        substring(endpoint_url FROM '^project:([0-9a-f-]{36})(?::environment:[0-9a-f-]{36})?:endpoint:[0-9a-f]{64}$')::uuid
    ) STORED NOT NULL,
    ADD COLUMN environment_id uuid GENERATED ALWAYS AS (
        substring(endpoint_url FROM '^project:[0-9a-f-]{36}:environment:([0-9a-f-]{36}):')::uuid
    ) STORED;

ALTER TABLE endpoint_health_scores ENABLE ROW LEVEL SECURITY;
ALTER TABLE endpoint_health_scores FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON endpoint_health_scores
    USING (((project_id = rls_project_id()) OR rls_platform()));
