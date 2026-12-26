-- The only reader of the recency of a bucket is the sampler of the tokens gauge, which takes the
-- newest few rows of a table that holds one row per project every fifteen seconds. The index on
-- updated_at made every take non-HOT: the update sets updated_at, so each trigger wrote a new
-- version of the row and an entry in the index and in the primary key. Without it a take is a HOT
-- update, and the sampler sorts the rows it reads.
DROP INDEX CONCURRENTLY IF EXISTS idx_project_rate_limits_updated_at_desc;
