-- A pipeline step asks for its approval in approvals, as a held action does. The table of its own goes.
SELECT set_config('app.platform_scope', 'on', true);
DELETE FROM timers WHERE kind = 'approval_timeout';
-- safety-ok: no deployed database has a pipeline run, so no approval waits in it
DROP TABLE pipeline_step_approvals;
DROP FUNCTION capture_pipeline_step_approval();
