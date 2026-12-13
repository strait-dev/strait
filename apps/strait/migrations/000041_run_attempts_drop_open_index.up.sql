-- Every reader of an open attempt reaches it by run and attempt number, through the unique key, and
-- tests outcome on the row. The partial index on open attempts has no reader of its own, and
-- because its predicate names outcome, ending an attempt could never be a HOT update: each close
-- wrote an entry in every index. Without it the close and a re-opening claim update the row in place.
DROP INDEX CONCURRENTLY IF EXISTS idx_run_attempts_open;
