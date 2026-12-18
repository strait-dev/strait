ALTER TABLE webhook_deliveries
    DROP CONSTRAINT webhook_deliveries_waiting_for_check,
    DROP CONSTRAINT webhook_deliveries_status_check,
    ADD CONSTRAINT webhook_deliveries_waiting_for_check
        CHECK (waiting_for IS NULL OR (waiting_for = 'url_approval' AND status = 'pending' AND next_retry_at IS NULL)) NOT VALID,
    ADD CONSTRAINT webhook_deliveries_status_check
        CHECK (status IN ('pending', 'delivered', 'failed', 'dead', 'canceled')) NOT VALID;
