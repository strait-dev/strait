-- Workflow runs on workers: what a worker serves, and the concurrency limits of workflows.

-- The build a connected worker runs and the workflows of it that it serves, so an engine of another
-- process sends a workflow call only to a worker that lists the workflow in the code version of the run.
ALTER TABLE workers ADD COLUMN code_version text;
ALTER TABLE workers ADD COLUMN workflow_slugs text[] DEFAULT '{}'::text[] NOT NULL;
-- code_version_since is when the worker started to serve its code version: a worker that connects again
-- with another build keeps its row. A run whose version no worker has served for a minute, while another
-- version has been served for as long, is answered version_gone (protocol, section 8).
ALTER TABLE workers ADD COLUMN code_version_since timestamp with time zone;

-- A workflow with max_concurrency or max_concurrency_per_key parks its runs as a job does, and a freed
-- slot releases them the same way.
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


CREATE OR REPLACE FUNCTION release_parked_on_slot_free() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
DECLARE
    v_job record;
BEGIN
    FOR v_job IN
        SELECT f.definition_id, array_agg(DISTINCT COALESCE(f.concurrency_key, '')) AS keys
        FROM freed f
        CROSS JOIN LATERAL (
            SELECT max_concurrency, max_concurrency_per_key FROM jobs WHERE id = f.definition_id
            UNION ALL
            SELECT max_concurrency, max_concurrency_per_key FROM workflows WHERE id = f.definition_id
        ) j
        WHERE COALESCE(j.max_concurrency, 0) > 0 OR COALESCE(j.max_concurrency_per_key, 0) > 0
        GROUP BY f.definition_id
        ORDER BY f.definition_id
    LOOP
        PERFORM queue_release_parked(v_job.definition_id, v_job.keys, 1000);
    END LOOP;
    RETURN NULL;
END;
$$;

