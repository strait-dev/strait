CREATE OR REPLACE FUNCTION notify_webhook_delivery() RETURNS trigger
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
DROP TRIGGER IF EXISTS webhook_deliveries_await_approval_again ON webhook_deliveries;
DROP TRIGGER IF EXISTS webhook_deliveries_await_approval ON webhook_deliveries;
DROP FUNCTION IF EXISTS webhook_delivery_await_approval();
DROP FUNCTION IF EXISTS webhook_url_review_lock_key(uuid);
DROP FUNCTION IF EXISTS webhook_url_needs_approval(uuid, text);
DROP FUNCTION IF EXISTS webhook_url_hash(text);
SELECT set_config('app.platform_scope', 'on', true);
-- What waits for an approval is sent, as when the review is turned off: without the column nothing
-- could find it again.
UPDATE webhook_deliveries SET next_retry_at = now(), waiting_for = NULL WHERE waiting_for IS NOT NULL;
ALTER TABLE webhook_deliveries DROP CONSTRAINT IF EXISTS webhook_deliveries_status_check;
ALTER TABLE webhook_deliveries DROP CONSTRAINT IF EXISTS webhook_deliveries_waiting_for_check;
ALTER TABLE webhook_deliveries DROP COLUMN IF EXISTS waiting_for;
DROP TABLE IF EXISTS webhook_url_approvals;
DROP TABLE IF EXISTS webhook_url_reviews;
