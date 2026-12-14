-- The rules of a runs row move from eleven checks into one that calls a function, and index_state gets
-- its value from a function. Nothing about which rows are allowed changes.
--
-- Postgres reads and plans the text of every check and generated column again for each statement that
-- inserts or updates a run, so their size is a cost of every statement and not of every row. A plpgsql
-- function is parsed and planned once for a session. One plain check with all the rules in it was no
-- cheaper than eleven.
--
-- A new rule of runs goes into run_rules_hold: replace the function, then validate the rows that exist
-- by adding the check again, because Postgres does not look at them when a function changes.
--
-- The rules, with the check each one was before:
--   state, with failure_reason   runs_state_check, runs_failure_reason_check,
--                                runs_failure_reason_state_check, runs_code_changed_check
--   kind, state and undo_state   runs_kind_check, runs_pipeline_check, runs_undo_state_check
--   dispatch_mode                runs_dispatch_mode_check
--   definition_id                runs_definition_check
--   payload and result           runs_one_payload_check, runs_one_result_check
--
-- kind, state and dispatch_mode are NOT NULL, so no comparison below is NULL and the function never
-- returns NULL, which a check would accept.
CREATE FUNCTION run_rules_hold(
    kind text, state text, failure_reason text, undo_state text, dispatch_mode text, definition_id uuid,
    payload jsonb, payload_ref jsonb, result jsonb, result_ref jsonb
) RETURNS boolean
    LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
    AS $$
BEGIN
    IF failure_reason IS NULL THEN
        IF state NOT IN ('scheduled', 'queued', 'running', 'waiting', 'paused',
                         'completed', 'timed_out', 'expired', 'canceled') THEN
            RETURN false;
        END IF;
    ELSIF state NOT IN ('failed', 'dead_letter')
       OR failure_reason NOT IN ('job_error', 'system_error', 'crash', 'non_retryable', 'unreachable', 'code_changed')
       OR (failure_reason = 'code_changed' AND state <> 'dead_letter') THEN
        RETURN false;
    END IF;

    IF kind = 'pipeline' THEN
        IF state NOT IN ('running', 'paused', 'completed', 'failed', 'timed_out', 'canceled')
           OR (undo_state IS NOT NULL
               AND (undo_state NOT IN ('running', 'done', 'failed')
                    OR state NOT IN ('failed', 'timed_out', 'canceled'))) THEN
            RETURN false;
        END IF;
    ELSIF undo_state IS NOT NULL OR kind NOT IN ('job', 'workflow', 'agent', 'external') THEN
        RETURN false;
    END IF;

    RETURN dispatch_mode IN ('http', 'worker')
        AND (definition_id IS NOT NULL OR kind = 'external')
        AND (payload IS NULL OR payload_ref IS NULL)
        AND (result IS NULL OR result_ref IS NULL);
END
$$;

CREATE FUNCTION run_index_state(kind text, state text) RETURNS text
    LANGUAGE plpgsql IMMUTABLE PARALLEL SAFE
    AS $$
BEGIN
    RETURN CASE
        WHEN kind = 'pipeline' THEN 'pipeline_' || state
        WHEN state IN ('queued', 'running') THEN 'active'
        ELSE state
    END;
END
$$;

-- The new expression writes the whole table again under ACCESS EXCLUSIVE, so every read and write of runs
-- waits until the file commits. The check is in the same statement because that rewrite reads each row
-- anyway.
-- safety-ok: one rewrite holds the lock, and a check validated in it adds no scan of its own
ALTER TABLE runs
    ALTER COLUMN index_state SET EXPRESSION AS (run_index_state(kind, state)),
    DROP CONSTRAINT runs_state_check,
    DROP CONSTRAINT runs_failure_reason_check,
    DROP CONSTRAINT runs_failure_reason_state_check,
    DROP CONSTRAINT runs_code_changed_check,
    DROP CONSTRAINT runs_kind_check,
    DROP CONSTRAINT runs_pipeline_check,
    DROP CONSTRAINT runs_undo_state_check,
    DROP CONSTRAINT runs_dispatch_mode_check,
    DROP CONSTRAINT runs_definition_check,
    DROP CONSTRAINT runs_one_payload_check,
    DROP CONSTRAINT runs_one_result_check,
    ADD CONSTRAINT runs_rules_check CHECK (run_rules_hold(
        kind, state, failure_reason, undo_state, dispatch_mode, definition_id,
        payload, payload_ref, result, result_ref));

-- The rewrite throws away what the planner knows of index_state, also in stats_runs_state. It is in this
-- transaction so that no statement is planned in between.
ANALYZE runs;
