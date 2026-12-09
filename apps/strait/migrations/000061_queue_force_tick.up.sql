-- Forces the next tick of a queue and runs the ticker for it in one call. The binary forced a tick
-- with one statement and ran the ticker with a second, so every forced tick cost two round trips
-- and two statements. The function runs with its caller's rights: the application role already
-- holds execute on both pgque functions (queue_grant_app_role), and nothing is widened.
CREATE FUNCTION queue_force_tick(p_queue text) RETURNS void
    LANGUAGE plpgsql
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    PERFORM pgque.force_next_tick(p_queue);
    PERFORM pgque.ticker(p_queue);
END;
$$;
