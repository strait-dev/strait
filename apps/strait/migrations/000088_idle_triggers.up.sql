-- A statement trigger fires once for its statement, also when the statement changed no row it cares for,
-- and the statement that ends a run names event_triggers and runs. Both functions below then set up a
-- join, one of them with an insert into the outbox, to find nothing. They now
-- look first. What they write and whom they wake does not change.
CREATE OR REPLACE FUNCTION capture_event_trigger()
 RETURNS trigger
 LANGUAGE plpgsql
AS $function$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM changed) THEN
        RETURN NULL;
    END IF;
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.environment_id, 'event_trigger.state_changed', 'event_trigger', n.id,
               jsonb_build_object(
                   'event_trigger_id', n.id, 'project_id', n.project_id, 'source_type', n.source_type,
                   'pipeline_run_id', n.pipeline_run_id, 'job_run_id', n.job_run_id,
                   'state', n.status, 'created_at', n.created_at, 'received_at', n.received_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.environment_id,
               CASE TG_OP WHEN 'INSERT' THEN 'event_trigger.created' ELSE 'event_trigger.deleted' END,
               'event_trigger', n.id,
               jsonb_build_object(
                   'event_trigger_id', n.id, 'project_id', n.project_id, 'source_type', n.source_type,
                   'pipeline_run_id', n.pipeline_run_id, 'job_run_id', n.job_run_id,
                   'state', n.status, 'created_at', n.created_at, 'received_at', n.received_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$function$;

CREATE OR REPLACE FUNCTION notify_queue_wake_update_stmt()
 RETURNS trigger
 LANGUAGE plpgsql
 SET client_min_messages TO 'notice'
AS $function$
DECLARE
  v_horizon timestamptz := clock_timestamp() + interval '2 seconds';
  v_queued boolean;
  v_due boolean;
BEGIN
  IF NOT EXISTS (SELECT 1 FROM new_rows WHERE state IN ('queued', 'waiting', 'scheduled')) THEN
    RETURN NULL;
  END IF;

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
$function$;
