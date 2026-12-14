-- A share is found by its project and the hash of its token.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_pipeline_simulations_share
    ON pipeline_simulations (project_id, share_token_hash) WHERE share_token_hash IS NOT NULL;
