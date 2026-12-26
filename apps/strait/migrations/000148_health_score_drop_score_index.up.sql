-- No query looks for a health score by its value: dispatch, the queue's gate and Insights read it by key. The
-- index cost an entry on every call that changed a score.
DROP INDEX CONCURRENTLY IF EXISTS idx_endpoint_health_scores_score;
