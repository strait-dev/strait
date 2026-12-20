-- The run.* events a subscription gets can be narrowed to some kinds of run, and to the runs that no other run started.
-- NULL kinds take every kind.
-- safety-ok: a project has at most 100 of these small rows, and no deployed database has any
ALTER TABLE webhook_subscriptions
    ADD COLUMN kinds text[],
    ADD COLUMN top_level_only boolean DEFAULT false NOT NULL,
    ADD CONSTRAINT webhook_subscriptions_kinds_check CHECK (
        kinds IS NULL OR (cardinality(kinds) > 0 AND array_position(kinds, NULL) IS NULL
            AND kinds <@ ARRAY['job', 'workflow', 'pipeline', 'agent', 'external']));

-- A migration runs as the owner, which row level security holds to a scope as well.
SELECT set_config('app.platform_scope', 'on', true);

-- run.<status> is the event of every kind from now on. A subscription that named run types only never heard of a
-- pipeline run, and one that named pipeline types only never heard of another, so each keeps what it got. One that
-- named both gets the new names for every kind: its secret and address stay one. A subscription to every type ('*')
-- keeps every kind.
UPDATE webhook_subscriptions s
SET event_types = (
        SELECT COALESCE(array_agg(named.type ORDER BY named.first), '{}')
        FROM (
            SELECT renamed.type, min(old.place * 10 + renamed.place) AS first
            FROM unnest(s.event_types) WITH ORDINALITY AS old(type, place)
            CROSS JOIN LATERAL unnest(CASE old.type
                WHEN 'pipeline.completed' THEN ARRAY['run.completed']
                WHEN 'pipeline.failed' THEN ARRAY['run.failed', 'run.timed_out', 'run.canceled']
                WHEN 'workflow_run.version_held' THEN ARRAY['run.version_held']
                ELSE ARRAY[old.type]
            END) WITH ORDINALITY AS renamed(type, place)
            GROUP BY renamed.type
        ) named),
    kinds = CASE
        WHEN '*' = ANY(s.event_types) THEN NULL
        WHEN s.event_types && ARRAY['pipeline.completed', 'pipeline.failed'] THEN
            CASE WHEN EXISTS (SELECT 1 FROM unnest(s.event_types) t WHERE t LIKE 'run.%' OR t = 'workflow_run.version_held')
                THEN NULL ELSE ARRAY['pipeline'] END
        WHEN EXISTS (SELECT 1 FROM unnest(s.event_types) t WHERE t LIKE 'run.%' OR t = 'workflow_run.version_held')
            THEN ARRAY['job', 'workflow']
    END
WHERE s.event_types && ARRAY['pipeline.completed', 'pipeline.failed', 'workflow_run.version_held']
   OR EXISTS (SELECT 1 FROM unnest(s.event_types) t WHERE t LIKE 'run.%');

-- Nothing is sent by an old name, so a subscription that names one would wait for nothing.
-- safety-ok: a project has at most 100 of these small rows, and no deployed database has any
ALTER TABLE webhook_subscriptions
    ADD CONSTRAINT webhook_subscriptions_event_types_check CHECK (
        NOT event_types && ARRAY['pipeline.completed', 'pipeline.failed', 'workflow_run.version_held']);
