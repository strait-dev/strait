CREATE OR REPLACE FUNCTION workflow_journal_counts(p_run uuid, p_claim bigint, p_met boolean, p_limit integer, p_keys uuid[],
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
