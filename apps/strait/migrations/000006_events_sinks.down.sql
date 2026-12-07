-- Reverses 000006_events_sinks.up.sql.
DROP TABLE IF EXISTS
    webhook_subscriptions,
    webhook_deliveries,
    notification_deliveries,
    notification_channels,
    log_drains,
    event_triggers,
    events,
    event_subscriptions,
    event_sources;
