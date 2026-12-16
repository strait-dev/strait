DROP TRIGGER IF EXISTS project_event_counts_remove ON events;
DROP TRIGGER IF EXISTS project_event_counts_add ON events;
DROP FUNCTION IF EXISTS project_event_counts_remove();
DROP FUNCTION IF EXISTS project_event_counts_add();
DROP TABLE IF EXISTS project_event_counts;
