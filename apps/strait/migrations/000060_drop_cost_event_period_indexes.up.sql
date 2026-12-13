-- Every completed run adds a row to billing_cost_events, and each secondary index is one more
-- b-tree insert and its WAL on that path. No query filters the table by period_date or by org_id:
-- cost totals read it by project and created_at, or by project and run, and the budget counters
-- by project and created_at. These two indexes only cost writes.
-- safety-ok: no reader uses either index, and DROP INDEX holds its lock for an instant
DROP INDEX idx_billing_cost_events_org_period;
-- safety-ok: same table and reason as the index above
DROP INDEX idx_billing_cost_events_project_period;
