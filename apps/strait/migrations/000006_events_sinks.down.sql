-- Reverses 000006_events_sinks.up.sql.
DROP TABLE IF EXISTS
    webhook_subscriptions,
    webhook_deliveries,
    notification_deliveries,
    notification_channels,
    log_drains,
    event_triggers,
    event_subscriptions,
    event_sources;
-- The publication option set above stays: the publication is the operator's, and its own
-- setup creates it with the same value.
