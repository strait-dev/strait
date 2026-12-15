-- workflow_journal_counts in three reads, each only when the save needs it. A save is judged after it holds the
-- attempt of its run, and every writer of journal rows holds that attempt, so the three reads see the same rows
-- although each takes a snapshot of its own (specs/groupcommit, rule 3).
--   fresh: the new keys, one probe of the primary key each.
--   total: the rows of the journal up to p_limit, read only when a key is new; a save of known keys adds no row
--          and is never over the limit.
--   others: the rows other claims first saved, read only for the first save of a call (p_met), planned each time.
-- plan_cache_mode: the journal is partitioned by run id, so the generic plan of each read costs more than a custom
-- one and plpgsql planned it again on every call, which cost more than the read. A generic plan prunes the
-- partitions when it runs and is planned once a session.
CREATE OR REPLACE FUNCTION workflow_journal_counts(p_run uuid, p_claim bigint, p_met boolean, p_limit integer,
    p_keys uuid[], OUT others bigint, OUT total bigint, OUT fresh bigint)
    LANGUAGE plpgsql VOLATILE
    SET search_path = public, pg_catalog, pg_temp
    SET plan_cache_mode = force_generic_plan
    AS $$
BEGIN
    -- A LATERAL with LIMIT is never made a join, so each key is one probe of the primary key, where NOT EXISTS
    -- could become an anti join that reads every row of the run.
    SELECT count(*) INTO fresh FROM unnest(p_keys) k(step_key)
    LEFT JOIN LATERAL (
        SELECT true AS saved FROM workflow_run_steps s WHERE s.run_id = p_run AND s.step_key = k.step_key LIMIT 1
    ) hit ON true
    WHERE hit.saved IS NULL;
    total := 0;
    IF fresh > 0 THEN
        SELECT count(*) INTO total FROM (SELECT 1 FROM workflow_run_steps s WHERE s.run_id = p_run LIMIT p_limit) c;
    END IF;
    others := 0;
    IF p_met THEN
        -- Planned on each call: once a call, and a custom plan reads a long journal faster than the generic one.
        EXECUTE 'SELECT count(*) FROM workflow_run_steps s
            WHERE s.run_id = $1 AND COALESCE(s.first_claim, s.saved_claim) <> $2'
        INTO others USING p_run, p_claim;
    END IF;
END
$$;
