-- A run whose concurrency key has room starts however many runs of full keys wait ahead of it. The release of
-- parked runs looked at the first 1000 runs of the job only, which the backlog of one full key could fill.

CREATE OR REPLACE FUNCTION queue_release_parked(p_job uuid, p_freed_keys text[], p_cap integer) RETURNS integer
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
DECLARE
    v_max integer;
    v_per_key integer;
    v_room integer;
    v_chosen uuid[];
    v_sent integer := 0;
    v_queue record;
    v_top uuid := nullif(current_setting('strait.park_top', true), '')::uuid;
BEGIN
    -- A park lock is waited for in job id order only: a transaction that frees slots of several
    -- jobs in separate statements comes to them in any order, and two such would wait for each
    -- other. For a job below one it has waited for, it takes the lock if nobody holds it and
    -- otherwise leaves the release to the reconciler. specs/parkorder models this.
    IF v_top IS NULL OR p_job >= v_top THEN
        PERFORM pg_advisory_xact_lock(queue_park_lock_key(p_job));
        PERFORM set_config('strait.park_top', p_job::text, true);
    ELSIF NOT pg_try_advisory_xact_lock(queue_park_lock_key(p_job)) THEN
        RETURN 0;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM run_parked WHERE definition_id = p_job AND released_at IS NULL AND gate IS NULL) THEN
        RETURN 0;
    END IF;
    -- The limits of a job that takes runs, or of a workflow. A workflow has no pause of its own and a
    -- disabled one keeps the runs it pinned, so only its limits hold its runs back.
    SELECT COALESCE(d.max_concurrency, 0), COALESCE(d.max_concurrency_per_key, 0)
    INTO v_max, v_per_key
    FROM (
        SELECT j.max_concurrency, j.max_concurrency_per_key FROM jobs j
        WHERE j.id = p_job AND j.enabled AND NOT j.paused
        UNION ALL
        SELECT w.max_concurrency, w.max_concurrency_per_key FROM workflows w WHERE w.id = p_job
    ) d;
    IF NOT FOUND THEN
        RETURN 0;
    END IF;

    v_room := p_cap;
    IF v_max > 0 THEN
        v_room := LEAST(p_cap, v_max
            - (SELECT count(*) FROM run_slots s WHERE s.definition_id = p_job)::integer
            - (SELECT count(*) FROM run_parked p
               JOIN runs r ON r.id = p.run_id AND r.state = 'queued' AND r.ready_generation = p.ready_generation
               WHERE p.definition_id = p_job AND p.released_at > now() - interval '20 seconds')::integer);
    END IF;
    IF v_room <= 0 THEN
        RETURN 0;
    END IF;

    IF v_per_key = 0 THEN
        SELECT array_agg(w.run_id) INTO v_chosen
        FROM (
            SELECT p.run_id
            FROM run_parked p
            JOIN runs r ON r.id = p.run_id AND r.state = 'queued' AND r.ready_generation = p.ready_generation
            WHERE p.definition_id = p_job AND p.released_at IS NULL AND p.gate IS NULL
              AND (r.next_retry_at IS NULL OR r.next_retry_at <= now())
              AND (r.deadline_at IS NULL OR r.deadline_at > now())
              AND (r.expires_at IS NULL OR r.expires_at > now() OR r.attempt <> 1
                   OR EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS DISTINCT FROM 'canceled'))
            ORDER BY p.priority DESC, p.run_created_at, p.run_id
            LIMIT v_room
        ) w;
    ELSE
        -- The runs ahead in the job's order, and those of the keys just freed, which may all
        -- sit behind the runs of full keys. When the view of the job's order was cut short and does
        -- not fill the room, the runs of full keys may hide a key with room anywhere behind it, so
        -- then every key that waits is looked at: one index step for each key and the next runs of
        -- those with room. A job with no limit of its own needs that only when no key is named: a
        -- freed slot of a key makes room for no other.
        WITH RECURSIVE front AS MATERIALIZED (
            SELECT p.run_id
            FROM run_parked p
            WHERE p.definition_id = p_job AND p.released_at IS NULL AND p.gate IS NULL
            ORDER BY p.priority DESC, p.run_created_at, p.run_id
            LIMIT 1000
        ),
        ahead AS (
            SELECT f.run_id FROM front f
            UNION
            SELECT k.run_id
            FROM unnest(p_freed_keys) AS f(key)
            CROSS JOIN LATERAL (
                SELECT p.run_id
                FROM run_parked p
                WHERE p.definition_id = p_job AND p.concurrency_key = f.key AND p.released_at IS NULL
                  AND p.gate IS NULL
                ORDER BY p.priority DESC, p.run_created_at, p.run_id
                LIMIT v_per_key
            ) k
        ),
        used AS MATERIALIZED (
            SELECT u.key, count(*) AS taken
            FROM (
                SELECT COALESCE(s.concurrency_key, '') AS key
                FROM run_slots s
                WHERE s.definition_id = p_job
                UNION ALL
                SELECT p.concurrency_key
                FROM run_parked p
                JOIN runs r ON r.id = p.run_id AND r.state = 'queued' AND r.ready_generation = p.ready_generation
                WHERE p.definition_id = p_job AND p.released_at > now() - interval '20 seconds'
            ) u
            GROUP BY u.key
        ),
        ranked AS (
            SELECT p.run_id, p.concurrency_key, p.priority, p.run_created_at,
                   row_number() OVER (PARTITION BY p.concurrency_key
                                      ORDER BY p.priority DESC, p.run_created_at, p.run_id) AS key_rank
            FROM ahead a
            JOIN run_parked p ON p.run_id = a.run_id
            JOIN runs r ON r.id = p.run_id AND r.state = 'queued' AND r.ready_generation = p.ready_generation
            WHERE (r.next_retry_at IS NULL OR r.next_retry_at <= now())
              AND (r.deadline_at IS NULL OR r.deadline_at > now())
              AND (r.expires_at IS NULL OR r.expires_at > now() OR r.attempt <> 1
                   OR EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS DISTINCT FROM 'canceled'))
        ),
        fits AS MATERIALIZED (
            SELECT k.run_id, k.priority, k.run_created_at
            FROM ranked k
            LEFT JOIN used u ON u.key = k.concurrency_key
            WHERE k.concurrency_key = '' OR k.key_rank <= v_per_key - COALESCE(u.taken, 0)
        ),
        short AS MATERIALIZED (
            SELECT (v_max > 0 OR cardinality(p_freed_keys) = 0)
                AND (SELECT count(*) FROM front) = 1000
                AND (SELECT count(*) FROM fits JOIN front USING (run_id)) < v_room AS yes
        ),
        waiting (key) AS (
            SELECT (SELECT p.concurrency_key
                    FROM run_parked p
                    WHERE p.definition_id = p_job AND p.released_at IS NULL AND p.gate IS NULL
                    ORDER BY p.concurrency_key
                    LIMIT 1)
            FROM short
            WHERE short.yes
            UNION ALL
            SELECT (SELECT p.concurrency_key
                    FROM run_parked p
                    WHERE p.definition_id = p_job AND p.released_at IS NULL AND p.gate IS NULL
                      AND p.concurrency_key > w.key
                    ORDER BY p.concurrency_key
                    LIMIT 1)
            FROM waiting w
            WHERE w.key IS NOT NULL
        ),
        behind AS (
            SELECT n.run_id, n.priority, n.run_created_at
            FROM waiting w
            LEFT JOIN used u ON u.key = w.key
            CROSS JOIN LATERAL (
                SELECT p.run_id, p.priority, p.run_created_at
                FROM run_parked p
                JOIN runs r ON r.id = p.run_id AND r.state = 'queued' AND r.ready_generation = p.ready_generation
                WHERE p.definition_id = p_job AND p.concurrency_key = w.key AND p.released_at IS NULL
                  AND p.gate IS NULL
                  AND (r.next_retry_at IS NULL OR r.next_retry_at <= now())
                  AND (r.deadline_at IS NULL OR r.deadline_at > now())
                  AND (r.expires_at IS NULL OR r.expires_at > now() OR r.attempt <> 1
                       OR EXISTS (SELECT 1 FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS DISTINCT FROM 'canceled'))
                ORDER BY p.priority DESC, p.run_created_at, p.run_id
                LIMIT CASE WHEN w.key = '' THEN v_room ELSE LEAST(v_room, v_per_key - COALESCE(u.taken, 0)) END
            ) n
            WHERE w.key = '' OR COALESCE(u.taken, 0) < v_per_key
        )
        SELECT array_agg(w.run_id) INTO v_chosen
        FROM (
            SELECT c.run_id
            FROM (SELECT * FROM fits UNION SELECT * FROM behind) c
            ORDER BY c.priority DESC, c.run_created_at, c.run_id
            LIMIT v_room
        ) w;
    END IF;
    IF v_chosen IS NULL THEN
        RETURN 0;
    END IF;

    -- A row a claim is deleting is waited for, and is gone when the wait ends: the claim commits
    -- without waiting for anything this transaction holds.
    FOR v_queue IN
        WITH locked AS (
            SELECT p.run_id
            FROM run_parked p
            WHERE p.run_id = ANY(v_chosen) AND p.released_at IS NULL
            ORDER BY p.run_id
            FOR UPDATE
        ),
        released AS (
            UPDATE run_parked p SET released_at = now()
            FROM locked l
            WHERE p.run_id = l.run_id
            RETURNING p.run_id, p.ready_generation, p.queue_name, p.payload, p.priority, p.run_created_at
        ),
        marked AS (
            INSERT INTO strait_pgque_ready_events (run_id, ready_generation)
            SELECT run_id, ready_generation FROM released ORDER BY run_id
            ON CONFLICT (run_id, ready_generation) DO UPDATE SET emitted_at = now()
        )
        SELECT queue_name, array_agg(payload ORDER BY priority DESC, run_created_at, run_id) AS payloads
        FROM released
        GROUP BY queue_name
        ORDER BY queue_name
    LOOP
        PERFORM queue_send_ready(v_queue.queue_name, v_queue.payloads);
        v_sent := v_sent + cardinality(v_queue.payloads);
    END LOOP;
    IF v_sent > 0 THEN
        RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_queue_wake';
    END IF;
    RETURN v_sent;
END;
$$;
