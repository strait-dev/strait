-- The open runs of one pipeline, for its run limit and the versions still in use. A read by project
-- and state passes over every open run of the project, and one by pipeline over all its history. It
-- takes the place of the index by state, which the sweep of stalled runs reads whole as it does this
-- one, so no run pays for an index more. It names all that the count for the run limit reads, so the
-- count reads no row of runs.
-- tenant-index: queue-scan
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_pipeline_definition_open
    ON runs (definition_id, project_id, index_state)
    WHERE kind = 'pipeline' AND index_state IN ('pipeline_running', 'pipeline_paused');
