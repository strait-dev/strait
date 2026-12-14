CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_job_groups_project_id_id ON job_groups (project_id, id);
