-- Reverses 000026_schedules.up.sql.
DROP TRIGGER IF EXISTS jobs_move_environment_rows ON jobs;
DROP FUNCTION IF EXISTS move_job_environment_rows();

DROP TRIGGER IF EXISTS project_settings_recheck_schedules_update ON project_settings;
DROP TRIGGER IF EXISTS project_settings_recheck_schedules_insert ON project_settings;
DROP FUNCTION IF EXISTS recheck_project_schedules();

DROP TRIGGER IF EXISTS workflows_arm_schedule_delete ON workflows;
DROP TRIGGER IF EXISTS workflows_arm_schedule_update ON workflows;
DROP TRIGGER IF EXISTS workflows_arm_schedule_insert ON workflows;
DROP FUNCTION IF EXISTS arm_workflow_schedule();

DROP TRIGGER IF EXISTS jobs_arm_schedule_delete ON jobs;
DROP TRIGGER IF EXISTS jobs_arm_schedule_update ON jobs;
DROP TRIGGER IF EXISTS jobs_arm_schedule_insert ON jobs;
DROP FUNCTION IF EXISTS arm_job_schedule();

DROP TABLE IF EXISTS schedules;
