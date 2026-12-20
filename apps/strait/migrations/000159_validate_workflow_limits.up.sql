-- workflow_limits added the check NOT VALID, so that it read no row while it held the lock that stops every statement
-- on the table. Validating lets rows be read and written as always.
ALTER TABLE project_settings VALIDATE CONSTRAINT project_settings_workflow_limits_check;
