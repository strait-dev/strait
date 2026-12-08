-- Frees the slot and the open attempt of a run that a claim took while the statement that moves the
-- run waited for its row lock.
--
-- A statement reads every table from the snapshot it took when it began. A move that waits for the
-- lock of a queued run reads the run again once the lock is free, so it moves the run the claim
-- made running, but it still reads run_slots and run_attempts as they were before the claim, and
-- the slot and the attempt the claim wrote are not in what it deletes or closes. A volatile
-- function takes a fresh snapshot for each query it runs, so it finds them.
--
-- seen_slots and seen_attempts hold the runs whose slot and open attempt the statement read from its
-- own snapshot: the statement frees those itself, with the outcome of the move, and they are left
-- alone here, because a row cannot be changed by two statements of one command. Every other open
-- attempt of the runs is a claim that made no call, so it ends canceled, as a run handed back to
-- the queue does. The runs are already locked by the caller, so the attempt locks taken here follow
-- the row locks, in run id order.
--
-- Returns the runs it found something to free for.
CREATE FUNCTION release_late_claims(run_ids uuid[], seen_slots uuid[], seen_attempts uuid[]) RETURNS SETOF uuid
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF run_ids IS NULL THEN
        RETURN;
    END IF;
    PERFORM 1 FROM run_attempts a
    WHERE a.run_id = ANY(run_ids) AND a.outcome IS NULL
      AND a.run_id <> ALL(COALESCE(seen_attempts, '{}'::uuid[]))
    ORDER BY a.run_id
    FOR NO KEY UPDATE;
    RETURN QUERY
    WITH closed AS (
        UPDATE run_attempts a SET
            outcome = 'canceled',
            finished_at = clock_timestamp(),
            duration_ms = (extract(epoch FROM clock_timestamp() - a.started_at) * 1000)::bigint
        WHERE a.run_id = ANY(run_ids) AND a.outcome IS NULL
          AND a.run_id <> ALL(COALESCE(seen_attempts, '{}'::uuid[]))
        RETURNING a.run_id
    ),
    freed AS (
        DELETE FROM run_slots s
        WHERE s.run_id = ANY(run_ids) AND s.run_id <> ALL(COALESCE(seen_slots, '{}'::uuid[]))
        RETURNING s.run_id
    )
    SELECT c.run_id FROM closed c
    UNION
    SELECT f.run_id FROM freed f;
END
$$;
