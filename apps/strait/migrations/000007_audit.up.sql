-- The Record (one hash chain per project), its signing keys, and the audit dead letter table.

-- One entry in a project's chain. seq is dense per project, and entry_hash covers the entry and
-- the entry before it. Rows are never updated.
CREATE TABLE record_entries (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    seq bigint NOT NULL,
    kind text DEFAULT 'audit_event'::text NOT NULL,
    action text NOT NULL,
    run_id uuid,
    action_id uuid,
    subject_type text DEFAULT ''::text NOT NULL,
    subject_id text DEFAULT ''::text NOT NULL,
    actor_type text DEFAULT ''::text NOT NULL,
    actor_id text DEFAULT ''::text NOT NULL,
    reason_code text DEFAULT ''::text NOT NULL,
    data jsonb DEFAULT '{}'::jsonb NOT NULL,
    data_hash text NOT NULL,
    prev_hash text NOT NULL,
    entry_hash text NOT NULL,
    signature text DEFAULT ''::text NOT NULL,
    key_epoch integer DEFAULT 0 NOT NULL,
    schema_version smallint DEFAULT 1 NOT NULL,
    remote_ip text DEFAULT ''::text NOT NULL,
    user_agent text DEFAULT ''::text NOT NULL,
    request_id text DEFAULT ''::text NOT NULL,
    trace_id text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT record_entries_pkey PRIMARY KEY (id),
    CONSTRAINT record_entries_seq_positive CHECK ((seq > 0)),
    CONSTRAINT record_entries_kind_check CHECK ((kind = ANY (ARRAY['audit_event'::text, 'action'::text, 'decision'::text, 'approval'::text])))
);

CREATE UNIQUE INDEX record_entries_project_seq ON record_entries USING btree (project_id, seq);

CREATE INDEX record_entries_project_action_id ON record_entries USING btree (project_id, action_id) WHERE (action_id IS NOT NULL);

CREATE INDEX record_entries_project_run_seq ON record_entries USING btree (project_id, run_id, seq) WHERE (run_id IS NOT NULL);

CREATE INDEX record_entries_project_kind_seq ON record_entries USING btree (project_id, kind, seq);

CREATE INDEX record_entries_project_created ON record_entries USING btree (project_id, created_at, id);

CREATE INDEX record_entries_project_actor_created ON record_entries USING btree (project_id, actor_id, created_at);

CREATE INDEX record_entries_project_subject_created ON record_entries USING btree (project_id, subject_type, subject_id, created_at);

-- The latest seq and entry_hash of each project's chain. An append locks this row, so appends in
-- one project are serialized and appends in different projects are not.
CREATE TABLE record_heads (
    project_id uuid NOT NULL,
    last_seq bigint DEFAULT 0 NOT NULL,
    last_hash text NOT NULL,
    key_epoch integer DEFAULT 0 NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT record_heads_pkey PRIMARY KEY (project_id)
) WITH (fillfactor = 70);

-- A signed anchor of the chain at one seq. A retention_anchor holds the hash of the last entry a
-- trim deleted, and verification of the surviving chain starts there.
CREATE TABLE record_checkpoints (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    seq bigint NOT NULL,
    entry_hash text NOT NULL,
    signature text DEFAULT ''::text NOT NULL,
    key_epoch integer DEFAULT 0 NOT NULL,
    signing_key_id uuid,
    kind text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT record_checkpoints_pkey PRIMARY KEY (id),
    CONSTRAINT record_checkpoints_kind_check CHECK ((kind = ANY (ARRAY['verified'::text, 'retention_anchor'::text])))
);

CREATE UNIQUE INDEX record_checkpoints_project_seq_kind ON record_checkpoints USING btree (project_id, seq, kind);

-- Stops retention from deleting a project's Record from from_seq on. A hold with no from_seq
-- covers the whole chain.
CREATE TABLE record_legal_holds (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    reason text NOT NULL,
    from_seq bigint,
    to_seq bigint,
    created_by text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    released_at timestamp with time zone,
    CONSTRAINT record_legal_holds_pkey PRIMARY KEY (id),
    CONSTRAINT record_legal_holds_range_check CHECK (((from_seq IS NULL) OR (to_seq IS NULL) OR (to_seq >= from_seq)))
);

CREATE INDEX record_legal_holds_project_active ON record_legal_holds USING btree (project_id) WHERE (released_at IS NULL);

CREATE TABLE audit_events_deadletter (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    actor_id text DEFAULT ''::text NOT NULL,
    actor_type text DEFAULT ''::text NOT NULL,
    action text NOT NULL,
    resource_type text NOT NULL,
    resource_id text DEFAULT ''::text NOT NULL,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    queued_at timestamp with time zone DEFAULT now() NOT NULL,
    last_error text DEFAULT ''::text NOT NULL,
    retry_count integer DEFAULT 0 NOT NULL,
    remote_ip text DEFAULT ''::text NOT NULL,
    user_agent text DEFAULT ''::text NOT NULL,
    request_id text DEFAULT ''::text NOT NULL,
    trace_id text DEFAULT ''::text NOT NULL,
    schema_version smallint DEFAULT 1 NOT NULL,
    is_anchor boolean DEFAULT false NOT NULL,
    rotation_epoch integer DEFAULT 0 NOT NULL,
    attempt_count integer DEFAULT 0 NOT NULL,
    reclaimed_event_id uuid,
    shard_id text DEFAULT ''::text NOT NULL
);

CREATE TABLE audit_signing_keys (
    project_id uuid NOT NULL,
    rotation_epoch integer NOT NULL,
    key_material bytea NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    created_by text,
    CONSTRAINT audit_signing_keys_key_material_length CHECK ((octet_length(key_material) >= 28))
);

ALTER TABLE ONLY audit_events_deadletter
    ADD CONSTRAINT audit_events_deadletter_pkey PRIMARY KEY (id);

ALTER TABLE ONLY audit_signing_keys
    ADD CONSTRAINT audit_signing_keys_pkey PRIMARY KEY (project_id, rotation_epoch);

CREATE INDEX idx_audit_events_deadletter_project_created ON audit_events_deadletter USING btree (project_id, created_at);

CREATE INDEX idx_audit_events_deadletter_project_queued ON audit_events_deadletter USING btree (project_id, queued_at);

-- The only way the application role removes entries: the oldest part of one chain, up to and
-- including p_through_seq. It refuses a range with no retention anchor, with an entry younger than
-- the one year minimum (one day of clock difference allowed), or under a legal hold, and a caller
-- scoped to another project.
CREATE FUNCTION record_trim(p_project_id uuid, p_through_seq bigint) RETURNS bigint
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = public, pg_temp
    AS $$
DECLARE
    removed bigint;
BEGIN
    IF COALESCE(current_setting('app.current_project_id', true), '') <> ''
        AND p_project_id IS DISTINCT FROM rls_project_id() THEN
        RAISE EXCEPTION 'record trim: project is outside the transaction scope'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF NOT EXISTS (
        SELECT 1
        FROM record_checkpoints c
        JOIN record_entries e ON e.project_id = c.project_id AND e.seq = c.seq AND e.entry_hash = c.entry_hash
        WHERE c.project_id = p_project_id AND c.seq = p_through_seq AND c.kind = 'retention_anchor'
    ) THEN
        RAISE EXCEPTION 'record trim: no retention anchor for seq %', p_through_seq
            USING ERRCODE = 'check_violation';
    END IF;
    IF EXISTS (
        SELECT 1 FROM record_entries
        WHERE project_id = p_project_id AND seq <= p_through_seq
          AND created_at > now() - interval '364 days'
    ) THEN
        RAISE EXCEPTION 'record trim: an entry up to seq % is younger than the minimum retention', p_through_seq
            USING ERRCODE = 'check_violation';
    END IF;
    IF EXISTS (
        SELECT 1 FROM record_legal_holds
        WHERE project_id = p_project_id AND released_at IS NULL
          AND COALESCE(from_seq, 1) <= p_through_seq
    ) THEN
        RAISE EXCEPTION 'record trim: seq % is under a legal hold', p_through_seq
            USING ERRCODE = 'check_violation';
    END IF;

    DELETE FROM record_entries WHERE project_id = p_project_id AND seq <= p_through_seq;
    GET DIAGNOSTICS removed = ROW_COUNT;
    RETURN removed;
END;
$$;

REVOKE ALL ON FUNCTION record_trim(uuid, bigint) FROM PUBLIC;

-- When the database saw each project soft-deleted, and when its purge removed the row. Only the
-- trigger below writes it, so the application role can move neither time.
CREATE TABLE project_tombstones (
    project_id uuid NOT NULL,
    deleted_at timestamp with time zone DEFAULT now() NOT NULL,
    purged_at timestamp with time zone,
    CONSTRAINT project_tombstones_pkey PRIMARY KEY (project_id)
);

CREATE FUNCTION project_tombstone() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = public, pg_temp
    AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        -- Only the purge marks a project before deleting its row.
        IF OLD.purge_started_at IS NOT NULL THEN
            UPDATE project_tombstones SET purged_at = now() WHERE project_id = OLD.id;
        END IF;
        RETURN OLD;
    END IF;
    IF NEW.deleted_at IS NULL THEN
        DELETE FROM project_tombstones WHERE project_id = NEW.id;
    ELSE
        INSERT INTO project_tombstones (project_id) VALUES (NEW.id) ON CONFLICT (project_id) DO NOTHING;
    END IF;
    RETURN NEW;
END;
$$;

REVOKE ALL ON FUNCTION project_tombstone() FROM PUBLIC;

CREATE TRIGGER project_tombstone AFTER UPDATE OF deleted_at OR DELETE ON projects
    FOR EACH ROW EXECUTE FUNCTION project_tombstone();

-- The only way a whole chain is removed: that of a project whose purge has finished. Only the
-- strait_purge role may call it, never the application role. It refuses a transaction not scoped to the project, a project that is live or still
-- being purged, one the database has not seen deleted for the 30 day revive window (one day of
-- clock difference allowed), and one under a legal hold. Each call removes up to p_limit entries,
-- oldest first; a call that removes fewer also removes the head, checkpoints, released holds,
-- signing keys, and undelivered entries.
CREATE FUNCTION record_purge_project(p_project_id uuid, p_limit bigint) RETURNS bigint
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = public, pg_temp
    AS $$
DECLARE
    removed bigint;
BEGIN
    IF p_project_id IS DISTINCT FROM rls_project_id() THEN
        RAISE EXCEPTION 'record purge: the transaction is not scoped to the project'
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    IF p_limit IS NULL OR p_limit < 1 THEN
        RAISE EXCEPTION 'record purge: the limit must be positive'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    -- Held until commit, so an append waits for the batch.
    PERFORM 1 FROM record_heads WHERE project_id = p_project_id FOR UPDATE;
    IF EXISTS (SELECT 1 FROM projects WHERE id = p_project_id)
        OR NOT EXISTS (
            SELECT 1 FROM project_tombstones
            WHERE project_id = p_project_id AND purged_at IS NOT NULL
              AND deleted_at <= now() - interval '29 days'
        ) THEN
        RAISE EXCEPTION 'record purge: the project has not finished its purge'
            USING ERRCODE = 'check_violation';
    END IF;
    IF EXISTS (SELECT 1 FROM record_legal_holds WHERE project_id = p_project_id AND released_at IS NULL) THEN
        RAISE EXCEPTION 'record purge: the record is under a legal hold'
            USING ERRCODE = 'check_violation';
    END IF;

    DELETE FROM record_entries WHERE id IN (
        SELECT id FROM record_entries WHERE project_id = p_project_id ORDER BY seq LIMIT p_limit);
    GET DIAGNOSTICS removed = ROW_COUNT;
    IF removed < p_limit THEN
        DELETE FROM record_checkpoints WHERE project_id = p_project_id;
        DELETE FROM record_legal_holds WHERE project_id = p_project_id AND released_at IS NOT NULL;
        DELETE FROM audit_signing_keys WHERE project_id = p_project_id;
        DELETE FROM audit_events_deadletter WHERE project_id = p_project_id;
        DELETE FROM record_heads WHERE project_id = p_project_id;
    END IF;
    RETURN removed;
END;
$$;

REVOKE ALL ON FUNCTION record_purge_project(uuid, bigint) FROM PUBLIC;

-- Gives an application role what the Record needs and nothing more: it appends and reads entries
-- and checkpoints, moves the head, manages legal holds, reads project tombstones, trims only through
-- record_trim, and cannot remove a chain. Run it again after any broad GRANT on all tables or
-- functions.
CREATE FUNCTION record_restrict_role(p_role name) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    EXECUTE format('REVOKE ALL ON record_entries, record_heads, record_checkpoints, record_legal_holds, project_tombstones FROM %I', p_role);
    EXECUTE format('GRANT SELECT, INSERT ON record_entries, record_checkpoints TO %I', p_role);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE ON record_heads, record_legal_holds TO %I', p_role);
    EXECUTE format('GRANT SELECT ON project_tombstones TO %I', p_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION record_trim(uuid, bigint) TO %I', p_role);
    EXECUTE format('REVOKE ALL ON FUNCTION record_purge_project(uuid, bigint) FROM %I', p_role);
END;
$$;

REVOKE ALL ON FUNCTION record_restrict_role(name) FROM PUBLIC;

-- Installs without the strait_app role get no restriction.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_app') THEN
        PERFORM record_restrict_role('strait_app');
    END IF;
END $$;

-- Gives the purge role what removing one purged chain needs and nothing more: it calls
-- record_purge_project and appends the entry about it to the platform chain. It reads no entry.
CREATE FUNCTION record_grant_purge_role(p_role name) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', p_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION record_purge_project(uuid, bigint) TO %I', p_role);
    EXECUTE format('GRANT INSERT ON record_entries, event_outbox TO %I', p_role);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE ON record_heads TO %I', p_role);
    EXECUTE format('GRANT SELECT, INSERT ON audit_signing_keys TO %I', p_role);
END;
$$;

REVOKE ALL ON FUNCTION record_grant_purge_role(name) FROM PUBLIC;

-- The role the scheduler removes purged chains with. An operator gives it a password to turn that
-- on. Roles belong to the cluster, so another database may have created it already. The last
-- migration grants it, once every table it writes exists.
DO $$ BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_purge') THEN
        CREATE ROLE strait_purge NOLOGIN NOBYPASSRLS;
    END IF;
EXCEPTION
    WHEN duplicate_object OR unique_violation THEN
        NULL;
    WHEN insufficient_privilege THEN
        RAISE WARNING 'cannot create the strait_purge role: create it, then run SELECT record_grant_purge_role(''strait_purge'')';
END $$;
