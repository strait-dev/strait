-- The branches of step.all, step.race and step.select (protocol.md, section 4). A branch path is a list of
-- segments <group name>:<counter of the group>:<label>, joined by "/", with %, / and : of a name or a label
-- written %25, %2F and %3A. The row that decides a group (a race, or an all that failed with failFast) has the
-- key of the group's name and counter in the path of its parent.

-- The three below use built-in functions only, and have no search_path of their own so that a statement can
-- inline them.

-- The text of a name or a label inside a branch path.
CREATE FUNCTION workflow_branch_escape(p_text text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN replace(replace(replace(p_text, '%', '%25'), '/', '%2F'), ':', '%3A');

-- A name or a label as the code wrote it. A % of the code is always %25 in a path, so %2F and %3A are only ever
-- an escaped / and :, and %25 goes last.
CREATE FUNCTION workflow_branch_unescape(p_text text) RETURNS text
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN replace(replace(replace(p_text, '%2F', '/'), '%3A', ':'), '%25', '%');

-- The key of a step, as domain.StepKey computes it: the first 16 bytes of a SHA-256 over the domain text, the
-- branch path, the name and the counter, each with its length in bytes as 8 bytes, big endian, in front.
CREATE FUNCTION workflow_step_key(p_branch text, p_name text, p_counter integer) RETURNS uuid
    LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
    RETURN encode(substring(sha256(
        int8send(octet_length('strait.workflow.step-key.v1')::bigint) || convert_to('strait.workflow.step-key.v1', 'UTF8') ||
        int8send(octet_length(p_branch)::bigint) || convert_to(p_branch, 'UTF8') ||
        int8send(octet_length(p_name)::bigint) || convert_to(p_name, 'UTF8') ||
        int8send(octet_length(p_counter::text)::bigint) || convert_to(p_counter::text, 'UTF8')
    ) FROM 1 FOR 16), 'hex')::uuid;

-- Whether a group that holds the branch was decided against it: a race that another branch won, or an all whose
-- failFast failure is saved. A wait that such a branch opens is closed at once (specs/workflowselect, rule 3).
-- It reads one journal row by its primary key for each segment of the path.
CREATE FUNCTION workflow_branch_lost(p_run uuid, p_branch text) RETURNS boolean
    LANGUAGE plpgsql STABLE STRICT PARALLEL SAFE
    SET search_path = public, pg_catalog, pg_temp
    AS $$
DECLARE
    segments text[];
    parts text[];
    parent text := '';
    decision record;
BEGIN
    IF p_branch = '' THEN
        RETURN false;
    END IF;
    segments := string_to_array(p_branch, '/');
    FOR i IN 1 .. array_length(segments, 1) LOOP
        parts := string_to_array(segments[i], ':');
        IF array_length(parts, 1) <> 3 OR parts[2] !~ '^(0|[1-9][0-9]{0,8})$' THEN
            RETURN false;
        END IF;
        SELECT s.kind, s.state, s.decided_by INTO decision
        FROM workflow_run_steps s
        WHERE s.run_id = p_run
          AND s.step_key = workflow_step_key(parent, workflow_branch_unescape(parts[1]), parts[2]::integer);
        IF FOUND AND (
            (decision.kind = 'race' AND decision.decided_by IS DISTINCT FROM workflow_branch_unescape(parts[3]))
            OR (decision.kind = 'all' AND decision.state = 'failed')) THEN
            RETURN true;
        END IF;
        parent := CASE WHEN i = 1 THEN segments[i] ELSE parent || '/' || segments[i] END;
    END LOOP;
    RETURN false;
END;
$$;
