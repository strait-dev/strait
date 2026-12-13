-- The outbox event a delivery announces, which is sent with it so a receiver can
-- tell two deliveries of one event from two events. Null for a delivery that no
-- event produced.
ALTER TABLE webhook_deliveries ADD COLUMN event_id uuid;
