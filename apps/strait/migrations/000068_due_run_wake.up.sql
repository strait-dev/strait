-- The wake functions of runs also tell the leader that releases scheduled runs, retries and
-- snoozes. It looks for the next due time every second, so only a run that became due within two
-- seconds has to wake it. The notice goes to the writing session, whose server notifies after the
-- commit (internal/wake). Each function still scans the rows of its statement once.
CREATE OR REPLACE FUNCTION notify_queue_wake_insert_stmt() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
DECLARE
  v_horizon timestamptz := clock_timestamp() + interval '2 seconds';
  v_queued boolean;
  v_due boolean;
BEGIN
  SELECT bool_or(state = 'queued'),
         bool_or((state = 'scheduled' AND scheduled_at <= v_horizon)
                 OR (state IN ('queued', 'waiting') AND next_retry_at <= v_horizon))
  INTO v_queued, v_due
  FROM new_rows;

  IF v_queued THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_queue_wake';
  END IF;
  IF v_due THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_due_runs';
  END IF;

  RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION notify_queue_wake_update_stmt() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
DECLARE
  v_horizon timestamptz := clock_timestamp() + interval '2 seconds';
  v_queued boolean;
  v_due boolean;
BEGIN
  -- A run becomes claimable when it is queued, or when the retry time of a queued run is
  -- cleared, which changes no state. It becomes due at a new time when its schedule or its retry
  -- time changes.
  SELECT bool_or(n.state = 'queued'
                 AND (o.state IS DISTINCT FROM n.state
                      OR (o.next_retry_at IS NOT NULL AND n.next_retry_at IS NULL))),
         bool_or((n.state = 'scheduled' AND n.scheduled_at <= v_horizon
                  AND (o.state <> 'scheduled' OR o.scheduled_at IS DISTINCT FROM n.scheduled_at))
                 OR (n.state IN ('queued', 'waiting') AND n.next_retry_at <= v_horizon
                     AND (o.state <> n.state OR o.next_retry_at IS DISTINCT FROM n.next_retry_at)))
  INTO v_queued, v_due
  FROM new_rows n
  JOIN old_rows o ON o.id = n.id
  WHERE n.state IN ('queued', 'waiting', 'scheduled');

  IF v_queued THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_queue_wake';
  END IF;
  IF v_due THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_due_runs';
  END IF;

  RETURN NULL;
END;
$$;
