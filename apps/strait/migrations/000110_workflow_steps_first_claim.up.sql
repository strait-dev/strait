-- The claim that first saved a row. saved_claim follows the next try of a step, so the met check of a call
-- counts by this one: a row that an earlier claim wrote stays a row the code met, also after a later claim
-- saved its retry (specs/workflowall-tools, MetFix). NULL on rows written before, and on rows of statements
-- that never retry a row, where saved_claim is the first claim.
ALTER TABLE workflow_run_steps ADD COLUMN first_claim bigint;

-- What the save of steps judges a save by: the rows other claims first saved (for met, only when p_met), the
-- rows of the journal up to p_limit, and how many of p_keys have no row yet. The save calls it once it holds
-- the attempt of the run. It is a VOLATILE plpgsql function, never inlined, so its query takes a snapshot of
-- its own at that moment: the snapshot of the save statement was taken before it waited for the lock, and does
-- not hold the rows that another save of the same call committed meanwhile (specs/groupcommit, rule 3).
CREATE FUNCTION workflow_journal_counts(p_run uuid, p_claim bigint, p_met boolean, p_limit integer, p_keys uuid[],
    OUT others bigint, OUT total bigint, OUT fresh bigint)
    LANGUAGE plpgsql VOLATILE
    SET search_path = public, pg_catalog, pg_temp
    AS $$
BEGIN
    SELECT
        CASE WHEN p_met THEN (
            SELECT count(*) FROM workflow_run_steps s
            WHERE s.run_id = p_run AND COALESCE(s.first_claim, s.saved_claim) <> p_claim) ELSE 0 END,
        (SELECT count(*) FROM (SELECT 1 FROM workflow_run_steps s WHERE s.run_id = p_run LIMIT p_limit) c),
        (SELECT count(*) FROM unnest(p_keys) k(step_key)
         WHERE NOT EXISTS (SELECT 1 FROM workflow_run_steps s WHERE s.run_id = p_run AND s.step_key = k.step_key))
    INTO others, total, fresh;
END
$$;
