DROP TRIGGER IF EXISTS workflow_run_cleanup ON runs;
DROP FUNCTION IF EXISTS workflow_run_cleanup();
DROP TABLE IF EXISTS workflow_run_pauses;
DROP TABLE IF EXISTS workflow_cleanups;
