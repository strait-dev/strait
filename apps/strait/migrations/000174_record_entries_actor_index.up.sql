-- The entries of an actor, without those of the event relay. The relay writes two entries for each
-- run as system:events, so they are most of a chain, and a list of them goes by the project and the
-- time. Replaces record_entries_project_actor_created.
CREATE INDEX CONCURRENTLY IF NOT EXISTS record_entries_project_other_actor_created
    ON record_entries (project_id, actor_id, created_at) WHERE actor_id <> 'system:events';
