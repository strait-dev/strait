-- The read of a limit in warn mode: it takes the lock of the meter and returns what each window [p_from, p_to) of
-- it has counted, as the two statements of enforce mode do. A run is created in the caller's transaction, and a
-- statement that fails ends that transaction, so here a lock that is not free in time, or a read that fails, is
-- returned as text and the run is created.
-- query_canceled is named because OTHERS does not catch a statement timeout.
CREATE FUNCTION usage_check_counts(p_lock text, p_project uuid, p_meter text, p_from date[], p_to date[],
    OUT used bigint[], OUT failure text)
    LANGUAGE plpgsql VOLATILE
    SET search_path = public, pg_catalog, pg_temp
    AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended(p_lock, 0));
    -- A statement of its own, so that its snapshot is taken after the wait for the lock.
    SELECT array_agg(LEAST(
        COALESCE((SELECT sum(d.amount) FROM usage_daily d
            WHERE d.project_id = p_project AND d.meter = p_meter AND d.day >= w.from_day AND d.day < w.to_day), 0)
        + COALESCE((SELECT sum(s.consumed) FROM usage_leases l JOIN usage_lease_shards s ON s.lease_id = l.id
            WHERE l.project_id = p_project AND l.meter = p_meter AND l.day >= w.from_day AND l.day < w.to_day), 0),
        9223372036854775807)::bigint ORDER BY w.i)
    INTO used FROM unnest(p_from, p_to) WITH ORDINALITY AS w(from_day, to_day, i);
EXCEPTION WHEN query_canceled OR OTHERS THEN
    used := NULL;
    failure := SQLSTATE || ' ' || SQLERRM;
END
$$;
