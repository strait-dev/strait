-- The event that announced the end of a fed run. The feed outlives the outbox row (7 days against 24 hours), so a
-- drain reads the event's id, sequence number and version from here. A row fed before this migration, or by an
-- instance of the earlier version, has no id and no number.
ALTER TABLE log_drain_feed
    ADD COLUMN event_id uuid,
    ADD COLUMN event_seq bigint,
    ADD COLUMN event_version integer DEFAULT 1 NOT NULL;
