-- Tells the writing session that its transaction owes the webhook delivery workers a wake, when
-- it queued a delivery that is due. The server sends the notification after the commit
-- (internal/wake). A delivery due later, a retry included, is found by the workers' poll.
CREATE FUNCTION notify_webhook_delivery() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM inserted
        WHERE status = 'pending' AND (next_retry_at IS NULL OR next_retry_at <= clock_timestamp() + interval '1 second')
    ) THEN
        RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_webhook_wake';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER webhook_deliveries_notify AFTER INSERT ON webhook_deliveries
    REFERENCING NEW TABLE AS inserted
    FOR EACH STATEMENT EXECUTE FUNCTION notify_webhook_delivery();
