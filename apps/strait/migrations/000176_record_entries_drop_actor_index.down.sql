CREATE INDEX CONCURRENTLY IF NOT EXISTS record_entries_project_actor_created
    ON record_entries (project_id, actor_id, created_at);
