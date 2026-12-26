-- The finished pipeline runs of a project, for retention and the statistics of a period.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_pipeline_finished
    ON runs (project_id, finished_at)
    WHERE index_state IN ('pipeline_completed', 'pipeline_failed', 'pipeline_timed_out', 'pipeline_canceled');
