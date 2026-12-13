-- Tells the writing session that its transaction owes the notification workers a wake, when it
-- queued a notification that is due. The server sends the notification after the commit
-- (internal/wake). A retry is found by the workers' poll.
CREATE FUNCTION notify_notification_delivery() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM inserted
        WHERE status = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= clock_timestamp() + interval '1 second')
    ) THEN
        RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_notification_wake';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER notification_deliveries_notify AFTER INSERT ON notification_deliveries
    REFERENCING NEW TABLE AS inserted
    FOR EACH STATEMENT EXECUTE FUNCTION notify_notification_delivery();
