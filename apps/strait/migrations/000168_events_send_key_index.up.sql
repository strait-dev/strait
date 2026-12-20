-- What the sends under one dedupe key stored for an event key, for the pages of a send by prefix.
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_events_send_key
    ON events (project_id, send_key, event_key) WHERE send_key IS NOT NULL;
