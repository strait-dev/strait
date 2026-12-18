DROP POLICY tenant_isolation ON endpoint_health_scores;

ALTER TABLE endpoint_health_scores NO FORCE ROW LEVEL SECURITY;
ALTER TABLE endpoint_health_scores DISABLE ROW LEVEL SECURITY;

ALTER TABLE endpoint_health_scores
    DROP COLUMN environment_id,
    DROP COLUMN project_id;
