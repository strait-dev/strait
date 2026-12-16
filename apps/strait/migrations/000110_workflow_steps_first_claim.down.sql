DROP FUNCTION IF EXISTS workflow_journal_counts(uuid, bigint, boolean, integer, uuid[]);
ALTER TABLE workflow_run_steps DROP COLUMN IF EXISTS first_claim;
