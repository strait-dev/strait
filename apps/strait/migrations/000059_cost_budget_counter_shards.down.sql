-- Fold what the shards hold back into the counter rows, then restore the functions that count
-- into the counter rows themselves.
UPDATE cost_budget_counters c
SET spent_microusd = LEAST(GREATEST(c.spent_microusd::numeric + s.spent, 0), 9223372036854775807)::bigint,
    reserved_microusd = LEAST(GREATEST(c.reserved_microusd::numeric + s.reserved, 0), 9223372036854775807)::bigint
FROM (
    SELECT budget_id, SUM(spent_microusd) AS spent, SUM(reserved_microusd) AS reserved
    FROM cost_budget_counter_shards GROUP BY budget_id
) s
WHERE c.budget_id = s.budget_id;

CREATE OR REPLACE FUNCTION seed_cost_budget_counter(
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

CREATE OR REPLACE FUNCTION count_cost_budgets(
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

    -- Only takes the row locks, in the order the other paths take them. It does not decide
    -- whether to count: a lock that waits on a row another transaction has just updated can
    -- return no row once the wait ends, and stopping there left the change out of the counter.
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

-- Last, because the seeding function of the up file depends on the table until it is replaced.
DROP TABLE cost_budget_counter_shards;
