SELECT set_config('app.platform_scope', 'on', true);

ALTER TABLE webhook_subscriptions DROP CONSTRAINT webhook_subscriptions_event_types_check;

-- In the schema before this one a pipeline run has names of its own. A subscription to pipeline runs only goes back to
-- them, and one that named both kinds gets them beside the run types. A filter that a customer set has no place there.
UPDATE webhook_subscriptions s
SET event_types = (
        SELECT COALESCE(array_agg(named.type ORDER BY named.first), '{}')
        FROM (
            SELECT renamed.type, min(new.place * 10 + renamed.place) AS first
            FROM unnest(s.event_types) WITH ORDINALITY AS new(type, place)
            CROSS JOIN LATERAL unnest(CASE
                WHEN new.type = 'run.version_held' THEN ARRAY['workflow_run.version_held']
                WHEN s.kinds IS NOT NULL AND NOT 'pipeline' = ANY(s.kinds) THEN ARRAY[new.type]
                WHEN new.type = 'run.completed' THEN
                    CASE WHEN s.kinds = ARRAY['pipeline'] THEN ARRAY['pipeline.completed'] ELSE ARRAY[new.type, 'pipeline.completed'] END
                WHEN new.type IN ('run.failed', 'run.timed_out', 'run.canceled') THEN
                    CASE WHEN s.kinds = ARRAY['pipeline'] THEN ARRAY['pipeline.failed'] ELSE ARRAY[new.type, 'pipeline.failed'] END
                ELSE ARRAY[new.type]
            END) WITH ORDINALITY AS renamed(type, place)
            GROUP BY renamed.type
        ) named)
WHERE EXISTS (SELECT 1 FROM unnest(s.event_types) t WHERE t LIKE 'run.%');

ALTER TABLE webhook_subscriptions
    DROP CONSTRAINT webhook_subscriptions_kinds_check,
    DROP COLUMN top_level_only,
    DROP COLUMN kinds;
