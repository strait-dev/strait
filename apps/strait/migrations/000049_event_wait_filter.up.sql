-- A wait names which events resolve it: an eventfilter expression read against the event's payload.
-- NULL resolves on any event, as a wait always has.
ALTER TABLE event_triggers ADD COLUMN filter_expr jsonb;
ALTER TABLE workflow_steps ADD COLUMN event_filter_expr jsonb;
ALTER TABLE workflow_version_steps ADD COLUMN event_filter_expr jsonb;
