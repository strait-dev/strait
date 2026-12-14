-- The statement that writes a pipeline run writes its event too, so no trigger on runs does it any more.
-- The triggers go in the release that adds those events: a run would get each event twice beside them.
DROP TRIGGER trg_runs_pipeline_insert_capture ON runs;
DROP TRIGGER trg_runs_pipeline_update_capture ON runs;
DROP TRIGGER trg_runs_pipeline_delete_capture ON runs;
DROP FUNCTION capture_pipeline_run();

-- safety-ok: nothing writes or reads the column
ALTER TABLE webhook_deliveries DROP COLUMN pipeline_run_id;
