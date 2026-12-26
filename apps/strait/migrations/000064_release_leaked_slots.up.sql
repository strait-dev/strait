-- Frees the slots, and ends the attempts, of claims that outlived their run.
--
-- A move that named no claim and waited for its run while the run was requeued and claimed again
-- left the slot of the second claim behind, and some moves its attempt too. Such a slot takes one
-- run off the limit of its job until the run is deleted. No move leaves one behind any more, so
-- this runs once.
--
-- The runs are locked first and their state is read again under the lock: a claim that takes a
-- queued run keeps the slot row it finds, so the slot of a run that has started since must stay.
-- release_late_claims then reads the slots and attempts as they are under the locks, and the
-- trigger on run_slots releases the parked runs the freed slots make room for. An unfinished run
-- keeps its open attempt, which it may have suspended and will continue.
WITH idle AS MATERIALIZED (
    SELECT r.id, r.state
    FROM run_slots s
    JOIN runs r ON r.id = s.run_id
    WHERE r.state <> 'running'
    ORDER BY r.id
    FOR UPDATE OF r
)
SELECT release_late_claims(
    array_agg(i.id),
    NULL,
    array_agg(i.id) FILTER (WHERE i.state IN ('scheduled', 'queued', 'waiting', 'paused')))
FROM idle i;
