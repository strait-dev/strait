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
