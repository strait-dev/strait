-- What each day or month budget has used, kept as a counter row so that admission does not sum
-- the ledger. spent is the ledger sum of the window the row covers; reserved is the sum of every
-- reservation row in the budget's scope. The ledger stays the record: a row can be dropped at any
-- time and is seeded again from it.
--
-- Triggers keep the rows, so every writer of the ledger and of reservations counts, including a
-- cascade from a deleted run and an instance of the previous release. A writer holds the budget
-- owner's seed lock shared until it commits, and seeding takes it exclusive, so a row seeded while
-- costs are written misses none. The owner is the organization, or the project when it has none.

CREATE TABLE cost_budget_counters (
    budget_id uuid NOT NULL,
    window_from timestamp with time zone NOT NULL,
    window_to timestamp with time zone NOT NULL,
    timezone text NOT NULL,
    spent_microusd bigint NOT NULL,
    reserved_microusd bigint NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT cost_budget_counters_pkey PRIMARY KEY (budget_id),
    CONSTRAINT cost_budget_counters_budget_id_fkey FOREIGN KEY (budget_id) REFERENCES cost_budgets(id) ON DELETE CASCADE
) WITH (fillfactor = 50);

CREATE FUNCTION cost_budget_owner(project uuid) RETURNS uuid
    LANGUAGE sql STABLE
    RETURN COALESCE((SELECT p.org_id FROM projects p WHERE p.id = project), project);

CREATE FUNCTION cost_budget_seed_key(owner uuid) RETURNS bigint
    LANGUAGE sql IMMUTABLE
    RETURN hashtextextended('cost_seed:' || owner::text, 0);

-- Fills the budget's row from the ledger and the reservations for the window given. The caller
-- holds the owner's seed lock exclusive and takes it in an earlier statement.
CREATE FUNCTION seed_cost_budget_counter(
    seeded uuid, covered_from timestamptz, covered_to timestamptz, covered_timezone text
) RETURNS void
    LANGUAGE sql
BEGIN ATOMIC
    INSERT INTO cost_budget_counters AS c
        (budget_id, window_from, window_to, timezone, spent_microusd, reserved_microusd)
    SELECT b.id, covered_from, covered_to, covered_timezone,
           LEAST(COALESCE((
               SELECT SUM(e.compute_cost_microusd) FROM billing_cost_events e
               WHERE e.project_id IN (SELECT p.id FROM projects p WHERE p.org_id = b.org_id
                                      UNION ALL SELECT b.project_id)
                 AND (b.scope_kind <> 'job' OR e.job_id = b.scope_id)
                 AND e.created_at >= covered_from AND e.created_at < covered_to
           ), 0), 9223372036854775807)::bigint,
           LEAST(COALESCE((
               SELECT SUM(r.amount_microusd) FROM cost_reservations r
               WHERE r.project_id IN (SELECT p.id FROM projects p WHERE p.org_id = b.org_id
                                      UNION ALL SELECT b.project_id)
                 AND (b.scope_kind <> 'job' OR r.job_id = b.scope_id)
           ), 0), 9223372036854775807)::bigint
    FROM cost_budgets b
    WHERE b.id = seeded AND b.period <> 'run' AND b.scope_kind <> 'agent'
    ON CONFLICT (budget_id) DO UPDATE
    SET window_from = EXCLUDED.window_from, window_to = EXCLUDED.window_to, timezone = EXCLUDED.timezone,
        spent_microusd = EXCLUDED.spent_microusd, reserved_microusd = EXCLUDED.reserved_microusd,
        updated_at = now();
END;

-- Adds changes of ledger rows (spent, dated) and of reservation rows (reserved) to the counters
-- of every budget they fall under. The rows are locked organization first, then by budget, which
-- is the order admission locks them in.
CREATE FUNCTION count_cost_budgets(
    projects_changed uuid[], jobs_changed uuid[], dated timestamptz[], spent bigint[], reserved bigint[]
) RETURNS void
    LANGUAGE plpgsql AS $$
BEGIN
    IF COALESCE(cardinality(projects_changed), 0) = 0 THEN
        RETURN;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(cost_budget_seed_key(o.owner))
    FROM (SELECT DISTINCT cost_budget_owner(d.project) AS owner
          FROM unnest(projects_changed) AS d(project) ORDER BY 1) o;

    PERFORM 1
    FROM cost_budget_counters c
    JOIN cost_budgets b ON b.id = c.budget_id
    WHERE b.id IN (
        SELECT own.id FROM cost_budgets own WHERE own.project_id = ANY (projects_changed)
        UNION ALL
        SELECT org.id FROM cost_budgets org
        WHERE org.org_id IN (SELECT p.org_id FROM projects p WHERE p.id = ANY (projects_changed))
    )
    ORDER BY (b.scope_kind <> 'organization'), b.id
    FOR UPDATE OF c;
    IF NOT FOUND THEN
        RETURN;
    END IF;

    UPDATE cost_budget_counters c
    SET spent_microusd = LEAST(GREATEST(c.spent_microusd::numeric + t.spent, 0), 9223372036854775807)::bigint,
        reserved_microusd = LEAST(GREATEST(c.reserved_microusd::numeric + t.reserved, 0), 9223372036854775807)::bigint,
        updated_at = now()
    FROM (
        SELECT b.id,
               COALESCE(SUM(d.spent) FILTER (WHERE d.dated >= w.window_from AND d.dated < w.window_to), 0) AS spent,
               COALESCE(SUM(d.reserved), 0) AS reserved
        FROM unnest(projects_changed, jobs_changed, dated, spent, reserved)
             AS d(project, job, dated, spent, reserved)
        JOIN LATERAL (
            SELECT own.id FROM cost_budgets own
            WHERE own.project_id = d.project
              AND (own.scope_kind = 'project' OR (own.scope_kind = 'job' AND own.scope_id = d.job))
            UNION ALL
            SELECT org.id FROM cost_budgets org
            JOIN projects p ON p.org_id = org.org_id
            WHERE p.id = d.project
        ) b ON true
        JOIN cost_budget_counters w ON w.budget_id = b.id
        GROUP BY b.id
    ) t
    WHERE c.budget_id = t.id;
END;
$$;

CREATE FUNCTION count_cost_reservations() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM count_cost_budgets(array_agg(project_id), array_agg(job_id), array_agg(created_at),
                                   array_agg(0::bigint), array_agg(amount_microusd))
        FROM added;
    ELSIF TG_OP = 'DELETE' THEN
        PERFORM count_cost_budgets(array_agg(project_id), array_agg(job_id), array_agg(created_at),
                                   array_agg(0::bigint), array_agg(-amount_microusd))
        FROM removed;
    ELSE
        PERFORM count_cost_budgets(array_agg(d.project_id), array_agg(d.job_id), array_agg(d.created_at),
                                   array_agg(0::bigint), array_agg(d.amount))
        FROM (SELECT project_id, job_id, created_at, amount_microusd AS amount FROM added
              UNION ALL
              SELECT project_id, job_id, created_at, -amount_microusd FROM removed) d;
    END IF;
    RETURN NULL;
END;
$$;

CREATE FUNCTION count_cost_events() RETURNS trigger
    LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        PERFORM count_cost_budgets(array_agg(project_id), array_agg(job_id), array_agg(created_at),
                                   array_agg(compute_cost_microusd), array_agg(0::bigint))
        FROM added;
    ELSE
        PERFORM count_cost_budgets(array_agg(project_id), array_agg(job_id), array_agg(created_at),
                                   array_agg(-compute_cost_microusd), array_agg(0::bigint))
        FROM removed;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER cost_reservations_count_insert AFTER INSERT ON cost_reservations
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION count_cost_reservations();
CREATE TRIGGER cost_reservations_count_update AFTER UPDATE ON cost_reservations
    REFERENCING OLD TABLE AS removed NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION count_cost_reservations();
CREATE TRIGGER cost_reservations_count_delete AFTER DELETE ON cost_reservations
    REFERENCING OLD TABLE AS removed FOR EACH STATEMENT EXECUTE FUNCTION count_cost_reservations();
CREATE TRIGGER billing_cost_events_count_insert AFTER INSERT ON billing_cost_events
    REFERENCING NEW TABLE AS added FOR EACH STATEMENT EXECUTE FUNCTION count_cost_events();
CREATE TRIGGER billing_cost_events_count_delete AFTER DELETE ON billing_cost_events
    REFERENCING OLD TABLE AS removed FOR EACH STATEMENT EXECUTE FUNCTION count_cost_events();

-- Fill the current window of every day and month budget. Creating the triggers blocks writers of
-- both tables until this file commits, so the rows start exact. A budget whose timezone this
-- server does not know is left out and seeded at its first admission.
SELECT seed_cost_budget_counter(
    b.id,
    w.local_from AT TIME ZONE z.zone,
    (w.local_from + ('1 ' || b.period)::interval) AT TIME ZONE z.zone,
    t.stored)
FROM cost_budgets b
LEFT JOIN project_settings s ON s.project_id = b.project_id
LEFT JOIN organizations o ON o.id = b.org_id
CROSS JOIN LATERAL (
    SELECT CASE WHEN b.project_id IS NULL THEN COALESCE(o.timezone, '') ELSE COALESCE(s.timezone, '') END AS stored
) t
CROSS JOIN LATERAL (SELECT COALESCE(NULLIF(t.stored, ''), 'UTC') AS zone) z
CROSS JOIN LATERAL (SELECT date_trunc(b.period, now() AT TIME ZONE z.zone) AS local_from) w
WHERE b.period <> 'run'
  AND b.scope_kind <> 'agent'
  AND EXISTS (SELECT 1 FROM pg_timezone_names n WHERE n.name = z.zone);
