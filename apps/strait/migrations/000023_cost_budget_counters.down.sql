-- Reverses 000023_cost_budget_counters.up.sql.
DROP TRIGGER IF EXISTS billing_cost_events_count_delete ON billing_cost_events;
DROP TRIGGER IF EXISTS billing_cost_events_count_insert ON billing_cost_events;
DROP TRIGGER IF EXISTS cost_reservations_count_delete ON cost_reservations;
DROP TRIGGER IF EXISTS cost_reservations_count_update ON cost_reservations;
DROP TRIGGER IF EXISTS cost_reservations_count_insert ON cost_reservations;
DROP FUNCTION IF EXISTS count_cost_events();
DROP FUNCTION IF EXISTS count_cost_reservations();
DROP FUNCTION IF EXISTS count_cost_budgets(uuid[], uuid[], timestamptz[], bigint[], bigint[]);
DROP FUNCTION IF EXISTS seed_cost_budget_counter(uuid, timestamptz, timestamptz, text);
DROP FUNCTION IF EXISTS cost_budget_seed_key(uuid);
DROP FUNCTION IF EXISTS cost_budget_owner(uuid);
-- safety-ok: the table was created by the up file; the ledger it counts is kept.
DROP TABLE IF EXISTS cost_budget_counters;
