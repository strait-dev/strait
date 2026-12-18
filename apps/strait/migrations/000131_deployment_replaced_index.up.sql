-- safety-ok: backs a foreign key, which Postgres checks by this column alone when a deployment is deleted
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_deployment_versions_replaced ON deployment_versions (replaced_deployment_id) WHERE replaced_deployment_id IS NOT NULL;
