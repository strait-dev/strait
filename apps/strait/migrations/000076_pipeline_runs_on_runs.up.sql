-- A pipeline run becomes a row of runs with kind pipeline. This file only makes room for it: no
-- statement writes one yet.
--
-- index_state gets words of its own for pipeline runs, pipeline_ and the state. Every index and every
-- statement that finds called runs by index_state then leaves pipeline runs out: they hold no slot and
-- no place in the queue, and a running one must not count as a queued run.
--
-- Postgres has to write the whole table again for a new expression, under ACCESS EXCLUSIVE: every read
-- and write of runs waits until the file commits. The columns and the checks are in the same statement
-- because that rewrite reads each row anyway, so they cost nothing more here and a scan each on their own.
-- safety-ok: one rewrite holds the lock, and checks validated in it add no scan of their own
ALTER TABLE runs
    ALTER COLUMN index_state SET EXPRESSION AS (
        CASE
            WHEN kind = 'pipeline' THEN 'pipeline_' || state
            WHEN state IN ('queued', 'running') THEN 'active'
            ELSE state
        END),
    ADD COLUMN trace_context jsonb,
    ADD COLUMN max_parallel_steps integer,
    ADD COLUMN pipeline_version_id text,
    ADD COLUMN pipeline_snapshot_id uuid,
    ADD COLUMN expected_completion_at timestamp with time zone,
    ADD COLUMN undo_state text,
    ADD CONSTRAINT runs_undo_state_check CHECK (undo_state IN ('running', 'done', 'failed')),
    -- The states a pipeline run can be in, and an undo only beside the final state of one that ended without
    -- completing. One check, because every insert and update of a run pays for each.
    ADD CONSTRAINT runs_pipeline_check CHECK (
        CASE
            WHEN kind = 'pipeline' THEN state IN ('running', 'paused', 'completed', 'failed', 'timed_out', 'canceled')
                AND (undo_state IS NULL OR state IN ('failed', 'timed_out', 'canceled'))
            ELSE undo_state IS NULL
        END);

-- The rewrite throws away what the planner knows of index_state, also in stats_runs_state. Without it a
-- scan of the due or live runs expects a share of the whole history. It is in this transaction so that no
-- statement is planned in between.
ANALYZE runs;
