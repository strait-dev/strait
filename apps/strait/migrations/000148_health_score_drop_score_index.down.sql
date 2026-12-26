CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_endpoint_health_scores_score ON endpoint_health_scores USING btree (health_score);
