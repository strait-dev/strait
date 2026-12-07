-- A step now advances its pipeline run in the transaction that ends it, so the
-- queue of progression events has no producer or consumer. v2 has no in-place
-- upgrade, so no released process reads these tables.

-- safety-ok: no released v2 process reads this table
DROP TABLE workflow_progression_event_claims;
-- safety-ok: no released v2 process reads this table
DROP TABLE workflow_progression_event_processed;
-- safety-ok: no released v2 process reads this table
DROP TABLE workflow_progression_events;
