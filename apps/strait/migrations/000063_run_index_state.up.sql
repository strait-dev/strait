-- index_state is state with queued and running folded into active, and the indexes that name a
-- state name it. A claim moves a run from queued to running, so it changes no indexed value and
-- is a HOT update: it writes no index entry. Postgres computes the column, so it cannot drift from
-- state. It has to be a stored column: an index on an expression over state counts as covering
-- state, and no update of state is then HOT. A query that finds runs by state names both columns,
-- index_state for the index and state for the truth.
--
-- Fill factor 50 leaves each page room for a second version of every row on it, which the HOT claim
-- of a page of fresh runs needs. It is set before the column is added, so the rewrite applies it.
ALTER TABLE runs SET (fillfactor = 50);

-- safety-ok: no v2 database holds live runs, so rewriting the table takes no time
ALTER TABLE runs ADD COLUMN index_state text GENERATED ALWAYS AS
    (CASE WHEN state IN ('queued', 'running') THEN 'active' ELSE state END) STORED;

-- Tells the planner that the two columns move together, or a query that names both expects too few
-- rows.
CREATE STATISTICS stats_runs_state (dependencies, mcv) ON state, index_state FROM runs;

-- safety-ok: no v2 database holds live runs, so the lock holds nothing up
DROP INDEX idx_runs_project_state, idx_runs_live, idx_runs_finished, idx_runs_dead_letter,
    idx_runs_due, idx_runs_wake_due, idx_runs_expires, idx_runs_held;

-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_project_state ON runs (project_id, index_state, created_at DESC);

-- Every scan of the runs that are not final, by state or by state and job. Finished runs are not
-- in it, so it stays the size of the backlog however long history grows.
-- tenant-index: queue-scan
-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_live ON runs (index_state, definition_id)
    WHERE index_state IN ('scheduled', 'active', 'waiting', 'paused');

-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_finished ON runs (project_id, finished_at)
    WHERE index_state IN ('completed', 'failed', 'timed_out', 'expired', 'canceled', 'dead_letter');

-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_dead_letter ON runs (project_id, definition_id)
    WHERE index_state = 'dead_letter' AND visible_until IS NULL;

-- tenant-index: queue-scan
-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_due ON runs (scheduled_at) WHERE index_state = 'scheduled';

-- Retry releases (active) and snooze wakes (waiting).
-- tenant-index: queue-scan
-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_wake_due ON runs (index_state, next_retry_at)
    WHERE next_retry_at IS NOT NULL AND index_state IN ('active', 'waiting');

-- tenant-index: queue-scan
-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_expires ON runs (expires_at)
    WHERE expires_at IS NOT NULL AND index_state IN ('scheduled', 'active');

-- The runs held on job dependencies, oldest first, for the sweep that releases them. A claim writes
-- started_at, so the index cannot name it: the query leaves out the started runs that wait.
-- tenant-index: queue-scan
-- safety-ok: no v2 database holds live runs, so the build takes no time
CREATE INDEX idx_runs_held ON runs (created_at, id)
    WHERE index_state = 'waiting' AND next_retry_at IS NULL;
