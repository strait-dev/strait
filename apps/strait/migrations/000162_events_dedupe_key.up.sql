-- A dedupe key names one event also when the event has no source, as a send by key alone has none
-- (triggers.Service.Send). In idx_events_dedupe two NULL sources differ, so such a key names any number of events.
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS idx_events_dedupe_key
    ON events (project_id, source_id, dedupe_key) NULLS NOT DISTINCT WHERE dedupe_key IS NOT NULL;
