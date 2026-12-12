CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_project_rate_limits_updated_at_desc ON project_rate_limits USING btree (updated_at DESC NULLS LAST);
