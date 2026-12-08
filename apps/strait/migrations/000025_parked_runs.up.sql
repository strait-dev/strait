-- A parked run is a queued run its job had no room for: over a concurrency limit, or paused or
-- disabled. The consumer that finds it so records it here and acks its ready event, so a backlog
-- behind a limit costs nothing until room appears. The transaction that makes room sends the
-- event again (queue_release_parked). A row counts only while its run is queued at its
-- ready_generation; retention deletes the others. specs/returnbatch models this.

-- A release sends through queue_send_ready. A database whose baseline predates it fails here
-- and not at its first freed slot.
SELECT 'queue_send_ready(text, text[])'::regprocedure;

CREATE TABLE run_parked (
    run_id uuid NOT NULL,
    project_id uuid NOT NULL,
    definition_id uuid NOT NULL,
    -- '' for a run without a key.
    concurrency_key text NOT NULL,
    ready_generation bigint NOT NULL,
    priority integer NOT NULL,
    run_created_at timestamp with time zone NOT NULL,
    -- The PgQue queue the ready event came from, and the event as it was sent.
    queue_name text NOT NULL,
    payload text NOT NULL,
    parked_at timestamp with time zone DEFAULT now() NOT NULL,
    -- NULL while the run waits for room. Set when its ready event is sent again.
    released_at timestamp with time zone,
    CONSTRAINT run_parked_pkey PRIMARY KEY (run_id)
)
WITH (fillfactor=80, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

CREATE INDEX idx_run_parked_project ON run_parked (project_id, definition_id);

-- tenant-index: queue-scan
CREATE INDEX idx_run_parked_waiting ON run_parked (definition_id, priority DESC, run_created_at, run_id)
    WHERE released_at IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_run_parked_waiting_key ON run_parked (definition_id, concurrency_key, priority DESC, run_created_at, run_id)
    WHERE released_at IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_run_parked_released ON run_parked (definition_id, released_at)
    WHERE released_at IS NOT NULL;

ALTER TABLE run_parked ENABLE ROW LEVEL SECURITY;
ALTER TABLE run_parked FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON run_parked
    USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

-- Parking a job's runs and releasing them take this lock, so a release cannot miss a run that
-- is being parked. It is not the claim's job lock: a release runs inside whatever transaction
-- freed a slot, which may hold run rows a claim is waiting for while it holds that one.
CREATE FUNCTION queue_park_lock_key(p_job uuid) RETURNS bigint
    LANGUAGE sql IMMUTABLE PARALLEL SAFE
    AS $$ SELECT hashtextextended('strait.park:' || p_job::text, 0) $$;

-- Sends the ready events of the parked runs a job has room for, at most p_cap of them, and
-- returns how many. p_freed_keys are the concurrency keys whose slots were just freed.
--
-- A released run takes up room until it is claimed, so two releases do not fill one slot. It
-- stops doing so 20 seconds after its release (queue.ReadyEmitStaleAfter), when its event is
-- taken for lost.
CREATE FUNCTION queue_release_parked(p_job uuid, p_freed_keys text[], p_cap integer) RETURNS integer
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
BEGIN
    PERFORM pg_advisory_xact_lock(queue_park_lock_key(p_job));
    IF NOT EXISTS (SELECT 1 FROM run_parked WHERE definition_id = p_job AND released_at IS NULL) THEN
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
            WHERE p.definition_id = p_job AND p.released_at IS NULL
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
             WHERE p.definition_id = p_job AND p.released_at IS NULL
             ORDER BY p.priority DESC, p.run_created_at, p.run_id
             LIMIT 1000)
            UNION
            SELECT k.run_id
            FROM unnest(p_freed_keys) AS f(key)
            CROSS JOIN LATERAL (
                SELECT p.run_id
                FROM run_parked p
                WHERE p.definition_id = p_job AND p.concurrency_key = f.key AND p.released_at IS NULL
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

-- Every way a run stops running deletes its slot, so a release here runs in the transaction
-- that freed the slot, whichever code wrote it. Jobs are taken in id order, as claims take them.
CREATE FUNCTION release_parked_on_slot_free() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job record;
BEGIN
    FOR v_job IN
        SELECT f.definition_id, array_agg(DISTINCT COALESCE(f.concurrency_key, '')) AS keys
        FROM freed f
        JOIN jobs j ON j.id = f.definition_id
        WHERE COALESCE(j.max_concurrency, 0) > 0 OR COALESCE(j.max_concurrency_per_key, 0) > 0
        GROUP BY f.definition_id
        ORDER BY f.definition_id
    LOOP
        PERFORM queue_release_parked(v_job.definition_id, v_job.keys, 1000);
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_run_slots_release_parked AFTER DELETE ON run_slots
    REFERENCING OLD TABLE AS freed
    FOR EACH STATEMENT EXECUTE FUNCTION release_parked_on_slot_free();

-- A job makes room when it resumes, is enabled, or has a limit raised or removed.
CREATE FUNCTION release_parked_on_job_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job record;
BEGIN
    FOR v_job IN
        SELECT n.id
        FROM new_jobs n
        JOIN old_jobs o ON o.id = n.id
        WHERE n.enabled AND NOT n.paused
          AND (NOT o.enabled OR o.paused
               OR (o.max_concurrency > 0
                   AND (COALESCE(n.max_concurrency, 0) = 0 OR n.max_concurrency > o.max_concurrency))
               OR (o.max_concurrency_per_key > 0
                   AND (COALESCE(n.max_concurrency_per_key, 0) = 0
                        OR n.max_concurrency_per_key > o.max_concurrency_per_key)))
        ORDER BY n.id
    LOOP
        PERFORM queue_release_parked(v_job.id, '{}', 1000);
    END LOOP;
    RETURN NULL;
END;
$$;

CREATE TRIGGER trg_jobs_release_parked AFTER UPDATE ON jobs
    REFERENCING OLD TABLE AS old_jobs NEW TABLE AS new_jobs
    FOR EACH STATEMENT EXECUTE FUNCTION release_parked_on_job_change();
