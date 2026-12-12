DROP TRIGGER IF EXISTS event_capture_insert ON workflow_step_approvals;
DROP TRIGGER IF EXISTS event_capture_update ON workflow_step_approvals;
DROP FUNCTION IF EXISTS capture_workflow_step_approval();
