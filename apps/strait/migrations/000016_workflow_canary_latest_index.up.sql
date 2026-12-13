CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_canary_deployments_workflow_latest ON canary_deployments (project_id, workflow_id, created_at DESC) WHERE workflow_id IS NOT NULL;
