CREATE INDEX CONCURRENTLY IF NOT EXISTS record_entries_project_subject_created
    ON record_entries (project_id, subject_type, subject_id, created_at);
