-- safety-ok: backs a foreign key, which Postgres checks by this column alone when a deployment is deleted
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_deployment_versions_rollback_from ON deployment_versions (rollback_from_deployment_id) WHERE rollback_from_deployment_id IS NOT NULL;
