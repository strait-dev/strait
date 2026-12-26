-- A run timeout now comes due from the timers table, whose (due_at) index finds the timers that
-- are due. Nothing lists runs by deadline_at any more, so this index only cost an entry per run
-- on insert and on every move to a state outside its predicate.
DROP INDEX CONCURRENTLY IF EXISTS idx_runs_deadline;
