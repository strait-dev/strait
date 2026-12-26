-- Every cost of a project updated the one counter row of each budget it falls under, and that
-- row stayed locked until the cost's transaction committed, so the costs of a budgeted project
-- finished one after another. The counter row now holds what the window had at its seeding and
-- does not change until the next seeding. What is counted after that goes into the shard rows
-- here, one set per budget, and a budget's use is the counter row plus the sum of its shards.
-- Two transactions wait for each other only when they count into the same shard.
--
-- A shard row carries a change, not a total, so it may be negative: a reservation that is
-- deleted on another connection than the one that wrote it leaves a negative reserved on the
-- one shard and a positive on the other. Only the sum is a count, and readers clamp it.
--
-- Admission no longer locks the counter rows to be alone with the budget. It takes a lock of
-- its own per budget, which counting a cost never takes (see ReserveCostBudgets), so claims
-- still decide one at a time and costs no longer wait for them or for each other.
CREATE TABLE cost_budget_counter_shards (
    budget_id uuid NOT NULL,
    shard smallint NOT NULL,
    spent_microusd bigint DEFAULT 0 NOT NULL,
    reserved_microusd bigint DEFAULT 0 NOT NULL,
    CONSTRAINT cost_budget_counter_shards_pkey PRIMARY KEY (budget_id, shard),
    CONSTRAINT cost_budget_counter_shards_shard_check CHECK (shard >= 0 AND shard < 16),
    CONSTRAINT cost_budget_counter_shards_budget_id_fkey FOREIGN KEY (budget_id) REFERENCES cost_budget_counters(budget_id) ON DELETE CASCADE
) WITH (fillfactor = 50);

-- Fills the budget's row from the ledger and the reservations for the window given, and drops
-- the shards the old window counted into. The caller holds the owner's seed lock exclusive, so
-- no transaction is counting into the shards while they go.
CREATE OR REPLACE FUNCTION seed_cost_budget_counter(
    seeded uuid, covered_from timestamptz, covered_to timestamptz, covered_timezone text
) RETURNS void
    LANGUAGE sql
BEGIN ATOMIC
    DELETE FROM cost_budget_counter_shards WHERE budget_id = seeded;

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

-- Adds changes of ledger rows (spent, dated) and of reservation rows (reserved) to the shard
-- of this connection, for every budget they fall under. A budget that has no counter for its
-- window is not counted: admission seeds it from the ledger. The shard rows are written
-- organization first, then by budget, so that two transactions on one shard never wait for each
-- other's rows in opposite orders.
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

    INSERT INTO cost_budget_counter_shards AS s (budget_id, shard, spent_microusd, reserved_microusd)
    SELECT t.id, mod(pg_backend_pid(), 16)::smallint,
           LEAST(GREATEST(t.spent, -9223372036854775807), 9223372036854775807)::bigint,
           LEAST(GREATEST(t.reserved, -9223372036854775807), 9223372036854775807)::bigint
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
    JOIN cost_budgets tb ON tb.id = t.id
    ORDER BY (tb.scope_kind <> 'organization'), t.id
    ON CONFLICT (budget_id, shard) DO UPDATE
    SET spent_microusd = LEAST(GREATEST(s.spent_microusd::numeric + EXCLUDED.spent_microusd, -9223372036854775807), 9223372036854775807)::bigint,
        reserved_microusd = LEAST(GREATEST(s.reserved_microusd::numeric + EXCLUDED.reserved_microusd, -9223372036854775807), 9223372036854775807)::bigint;
END;
$$;
