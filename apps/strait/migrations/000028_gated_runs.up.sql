-- A run its endpoint's gate refused (open circuit or unhealthy endpoint) is parked behind that
-- gate: gate holds the endpoint key. Freed slots do not release it. The ready-run reconciler
-- releases one such run when the endpoint is owed a probe, and clears gate once it is open, after
-- which the run waits only for its job's limits. specs/gatepark models this.

-- The binary receives through queue_receive. A database whose baseline predates it fails here and
-- not at its first claim.
SELECT 'queue_receive(text, text, integer)'::regprocedure;

ALTER TABLE run_parked ADD COLUMN gate text;
-- The run's attempt when it was gated, so a probe goes to the run that has made the fewest.
ALTER TABLE run_parked ADD COLUMN attempt integer;

-- The waiting indexes leave gated rows out, so a gated backlog costs a freed slot nothing.
-- run_parked holds only queued runs waiting for room and no released deployment has it, so
-- rebuilding its indexes blocks nothing.
-- safety-ok: see above
DROP INDEX idx_run_parked_waiting;
-- safety-ok: see above
DROP INDEX idx_run_parked_waiting_key;

-- safety-ok: see above
-- tenant-index: queue-scan
CREATE INDEX idx_run_parked_waiting ON run_parked (definition_id, priority DESC, run_created_at, run_id)
    WHERE released_at IS NULL AND gate IS NULL;

-- safety-ok: see above
-- tenant-index: queue-scan
CREATE INDEX idx_run_parked_waiting_key ON run_parked (definition_id, concurrency_key, priority DESC, run_created_at, run_id)
    WHERE released_at IS NULL AND gate IS NULL;

-- safety-ok: see above
-- tenant-index: queue-scan
CREATE INDEX idx_run_parked_gated ON run_parked (gate, attempt, priority DESC, run_created_at, run_id)
    WHERE released_at IS NULL AND gate IS NOT NULL;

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
    SELECT COALESCE(j.max_concurrency, 0), COALESCE(j.max_concurrency_per_key, 0)
    INTO v_max, v_per_key
    FROM jobs j
    WHERE j.id = p_job AND j.enabled AND NOT j.paused;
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
        -- sit behind the runs of full keys.
        WITH ahead AS (
            (SELECT p.run_id
             FROM run_parked p
             WHERE p.definition_id = p_job AND p.released_at IS NULL AND p.gate IS NULL
             ORDER BY p.priority DESC, p.run_created_at, p.run_id
             LIMIT 1000)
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
        used AS (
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
        )
        SELECT array_agg(w.run_id) INTO v_chosen
        FROM (
            SELECT k.run_id
            FROM ranked k
            LEFT JOIN used u ON u.key = k.concurrency_key
            WHERE k.concurrency_key = '' OR k.key_rank <= v_per_key - COALESCE(u.taken, 0)
            ORDER BY k.priority DESC, k.run_created_at, k.run_id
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

CREATE OR REPLACE FUNCTION release_parked_on_job_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job record;
BEGIN
    FOR v_job IN
        SELECT n.id, n.endpoint_url IS DISTINCT FROM o.endpoint_url AS moved
        FROM new_jobs n
        JOIN old_jobs o ON o.id = n.id
        WHERE n.endpoint_url IS DISTINCT FROM o.endpoint_url
           OR (n.enabled AND NOT n.paused
               AND (NOT o.enabled OR o.paused
                    OR (o.max_concurrency > 0
                        AND (COALESCE(n.max_concurrency, 0) = 0 OR n.max_concurrency > o.max_concurrency))
                    OR (o.max_concurrency_per_key > 0
                        AND (COALESCE(n.max_concurrency_per_key, 0) = 0
                             OR n.max_concurrency_per_key > o.max_concurrency_per_key))))
        ORDER BY n.id
    LOOP
        -- The runs of a job that calls another endpoint leave the old one's gate.
        IF v_job.moved THEN
            UPDATE run_parked SET gate = NULL WHERE definition_id = v_job.id AND gate IS NOT NULL;
        END IF;
        PERFORM queue_release_parked(v_job.id, '{}', 1000);
    END LOOP;
    RETURN NULL;
END;
$$;
