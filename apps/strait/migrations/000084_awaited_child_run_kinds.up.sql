-- end_awaited_child queues the parent of a child that ended. A pipeline run is never queued and only
-- its own writer moves it, so the function does not lock, close a wait of, or queue one. Nothing else
-- in the function changes.
CREATE OR REPLACE FUNCTION end_awaited_child(parent uuid, wait_key text) RETURNS SETOF runs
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
    SELECT state INTO parent_state FROM runs
    WHERE id = parent AND kind <> 'pipeline' FOR NO KEY UPDATE;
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
