-- record_entries_project_other_actor_created serves the list and the export of an actor. This index
-- also held the two entries the relay writes for each run, which no read looks up by actor.
DROP INDEX CONCURRENTLY IF EXISTS record_entries_project_actor_created;
