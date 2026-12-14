-- One pipeline run for each time a schedule fires.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_runs_pipeline_cron_fire
    ON runs (project_id, definition_id, (tags ->> 'cron_fire_key'))
    WHERE kind = 'pipeline' AND triggered_by = 'cron';
