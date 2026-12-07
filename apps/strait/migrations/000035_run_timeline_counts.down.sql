UPDATE runs r SET timeline_events = c.events, timeline_dropped = c.dropped
FROM run_timeline_counts c
WHERE c.run_id = r.id;

CREATE OR REPLACE TRIGGER trg_runs_touch BEFORE UPDATE ON runs
    FOR EACH ROW
    WHEN (OLD.state IS DISTINCT FROM NEW.state
          OR (OLD.timeline_events = NEW.timeline_events AND OLD.timeline_dropped = NEW.timeline_dropped))
    EXECUTE FUNCTION touch_run_updated_at();

DROP TABLE run_timeline_counts;
