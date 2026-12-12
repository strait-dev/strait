-- How many event waits each run holds open for children it spawned, and how many runs it has
-- started. The statement that ends an awaited child closes that child's wait and subtracts from the
-- row, and the one that takes it to zero queues the waiting parent, so a child end reads one row
-- however many siblings it has. A spawn reads the number started from the row it locks.
CREATE TABLE run_child_waits (
    run_id uuid NOT NULL,
    remaining_children integer DEFAULT 0 NOT NULL,
    -- runs.ready_generation of the wait the count belongs to, so a later wait starts again.
    awaiting_generation bigint,
    -- Runs ever spawned or continued from this one, held to max_child_runs.
    started_children integer DEFAULT 0 NOT NULL,
    CONSTRAINT run_child_waits_pkey PRIMARY KEY (run_id)
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

INSERT INTO run_child_waits (run_id, started_children)
SELECT link.run_id, count(*)
FROM runs r
CROSS JOIN LATERAL (VALUES (r.parent_run_id), (r.continued_from_run_id)) AS link (run_id)
WHERE link.run_id IS NOT NULL
GROUP BY link.run_id;

INSERT INTO run_child_waits (run_id, remaining_children, awaiting_generation)
SELECT r.id, count(*), r.ready_generation
FROM runs r
JOIN event_triggers t ON t.job_run_id = r.id
WHERE r.state = 'waiting' AND t.status = 'waiting' AND t.event_key LIKE 'spawn-await:%'
GROUP BY r.id, r.ready_generation
ON CONFLICT (run_id) DO UPDATE SET
    remaining_children = EXCLUDED.remaining_children,
    awaiting_generation = EXCLUDED.awaiting_generation;

-- Closes the event wait a parent holds on one child that has finished, and queues the parent when no
-- wait is left. The statement that moves runs calls it only for a child with an open wait, so the
-- move of any other run carries none of these writes.
--
-- The locks are taken in the order the other writers take them: the counter, as a spawn does, then
-- the parent row, then its wait, as a move of the parent does. Each statement sees what committed
-- before it, so the end that waited for another child's reads the count that one left. IS NOT
-- DISTINCT FROM keeps the run id out of the index choice: a parent may hold thousands of waits, and
-- the child's own is found by its event key.
--
-- A run id is looked up as BETWEEN id AND id, which means the same as equality and is estimated
-- from the histogram. As an equality it is estimated from the share of the run that holds most
-- of the waits, which made the planner read the whole table for the wait of any other run.
--
-- ROWS 1 is what the function returns at most: the parent it queues. The default of 1000 made the
-- planner take the statement that moves a run for one that queues a thousand, and plan every
-- effect that reads the result with hash joins; a move that ends no awaited child paid for it.
CREATE FUNCTION end_awaited_child(parent uuid, wait_key text) RETURNS SETOF runs
    LANGUAGE plpgsql
    ROWS 1
    AS $$
DECLARE
    parent_state text;
    open_children integer;
BEGIN
    PERFORM 1 FROM run_child_waits WHERE run_id = parent FOR UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    SELECT state INTO parent_state FROM runs WHERE id = parent FOR NO KEY UPDATE;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE event_triggers SET status = 'canceled', error = 'child run finished'
    WHERE job_run_id IS NOT DISTINCT FROM parent AND status = 'waiting' AND event_key = wait_key;
    IF NOT FOUND THEN
        RETURN;
    END IF;
    UPDATE run_child_waits SET remaining_children = remaining_children - 1
    WHERE run_id = parent RETURNING remaining_children INTO open_children;
    IF open_children > 0 OR parent_state <> 'waiting' THEN
        RETURN;
    END IF;
    IF EXISTS (SELECT 1 FROM event_triggers
               WHERE job_run_id BETWEEN parent AND parent AND status = 'waiting'
                 AND NOT starts_with(event_key, 'spawn-await:')) THEN
        RETURN;
    END IF;
    -- A run that is queued again has stopped waiting for the children it spawned.
    UPDATE event_triggers SET status = 'canceled', error = 'job run resumed'
    WHERE job_run_id BETWEEN parent AND parent AND status = 'waiting';
    RETURN QUERY
    UPDATE runs r SET
        state = 'queued', failure_reason = NULL, ready_generation = r.ready_generation + 1,
        queued_at = now(), started_at = NULL, finished_at = NULL, next_retry_at = NULL
    WHERE r.id = parent
    RETURNING r.*;
END
$$;
