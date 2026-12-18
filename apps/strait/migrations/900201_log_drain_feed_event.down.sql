ALTER TABLE log_drain_feed
    DROP COLUMN event_version,
    DROP COLUMN event_seq,
    DROP COLUMN event_id;
