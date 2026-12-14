CREATE OR REPLACE FUNCTION notify_queue_wake_insert_stmt() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
DECLARE
  queued_count bigint;
BEGIN
  SELECT COUNT(*) INTO queued_count
  FROM new_rows
  WHERE state = 'queued';

  IF queued_count > 0 THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_queue_wake';
  END IF;

  RETURN NULL;
END;
$$;

CREATE OR REPLACE FUNCTION notify_queue_wake_update_stmt() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
DECLARE
  queued_count bigint;
BEGIN
  -- A run becomes claimable when it is queued, or when the retry time of a queued run is
  -- cleared, which changes no state.
  SELECT COUNT(*) INTO queued_count
  FROM new_rows n
  JOIN old_rows o ON o.id = n.id
  WHERE n.state = 'queued'
    AND (o.state IS DISTINCT FROM n.state
         OR (o.next_retry_at IS NOT NULL AND n.next_retry_at IS NULL));

  IF queued_count > 0 THEN
    RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_queue_wake';
  END IF;

  RETURN NULL;
END;
$$;
