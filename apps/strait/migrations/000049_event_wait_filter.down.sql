ALTER TABLE workflow_version_steps DROP COLUMN event_filter_expr;
ALTER TABLE workflow_steps DROP COLUMN event_filter_expr;
ALTER TABLE event_triggers DROP COLUMN filter_expr;
