-- Tells the writing session that its transaction owes the log drain workers a wake, when the event
-- relay fed them a finished run. The server sends the notification after the commit
-- (internal/wake).
CREATE FUNCTION notify_log_drain_feed() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM inserted) THEN
        RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_log_drain_wake';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER log_drain_feed_notify AFTER INSERT ON log_drain_feed
    REFERENCING NEW TABLE AS inserted
    FOR EACH STATEMENT EXECUTE FUNCTION notify_log_drain_feed();
