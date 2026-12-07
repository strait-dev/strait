-- How many timeline events each run has been given. The count lives apart from the run so that
-- a log line does not write a new version of the run row. State moves and events both upsert it,
-- which keeps the cap of 10,000 exact between them.
CREATE TABLE run_timeline_counts (
    run_id uuid NOT NULL,
    events integer DEFAULT 0 NOT NULL,
    dropped integer DEFAULT 0 NOT NULL,
    CONSTRAINT run_timeline_counts_pkey PRIMARY KEY (run_id)
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

INSERT INTO run_timeline_counts (run_id, events, dropped)
SELECT id, timeline_events, timeline_dropped FROM runs WHERE timeline_events > 0;

-- runs.timeline_events and runs.timeline_dropped are no longer read or written; a later
-- migration drops them. Every update of a run is now a change to it.
CREATE OR REPLACE TRIGGER trg_runs_touch BEFORE UPDATE ON runs
    FOR EACH ROW
    EXECUTE FUNCTION touch_run_updated_at();
