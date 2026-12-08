-- Event outbox: the table every committed change that others must hear about is written to, in
-- the transaction that made the change, and the triggers that capture changes whose writers do
-- not publish from Go.

-- seq is the order the relay publishes in. id is the event id consumers deduplicate on; it is a
-- UUIDv7, so a range of ids is a range of time and the table is partitioned by day on it.
CREATE TABLE event_outbox (
    seq bigint GENERATED ALWAYS AS IDENTITY,
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    topic text NOT NULL,
    aggregate_type text NOT NULL,
    aggregate_id text NOT NULL,
    payload jsonb NOT NULL,
    trace_context text,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    published_at timestamp with time zone,
    exported_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    next_attempt_at timestamp with time zone,
    last_error text,
    failed_at timestamp with time zone,
    CONSTRAINT event_outbox_pkey PRIMARY KEY (id)
)
PARTITION BY RANGE (id);

-- Every row is written once and updated up to twice (published, exported), and no update can be
-- HOT because the pending and unexported indexes test those columns. Fill factor 50 leaves room
-- for both new versions on the row's page, where a write logs only what changed.
-- Rows land here only when no day partition covers their id.
CREATE TABLE event_outbox_default PARTITION OF event_outbox DEFAULT
WITH (fillfactor=50, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02);

-- The first days. The relay creates later ones ahead of time.
DO $$
DECLARE
    day date;
    lower_ms bigint;
BEGIN
    FOR day IN
        SELECT generate_series(
            (now() AT TIME ZONE 'UTC')::date - 1,
            (now() AT TIME ZONE 'UTC')::date + 7,
            interval '1 day')::date
    LOOP
        lower_ms := (extract(epoch FROM day::timestamp AT TIME ZONE 'UTC') * 1000)::bigint;
        EXECUTE format(
            'CREATE TABLE %I PARTITION OF event_outbox FOR VALUES FROM (%L) TO (%L) '
            'WITH (fillfactor=50, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02)',
            'event_outbox_p' || to_char(day, 'YYYYMMDD'),
            (lpad(to_hex(lower_ms), 12, '0') || repeat('0', 20))::uuid,
            (lpad(to_hex(lower_ms + 86400000), 12, '0') || repeat('0', 20))::uuid
        );
    END LOOP;
END
$$;

-- tenant-index: queue-scan
CREATE INDEX idx_event_outbox_pending ON event_outbox (seq)
    WHERE published_at IS NULL AND failed_at IS NULL;

CREATE INDEX idx_event_outbox_backoff ON event_outbox (project_id, aggregate_type, aggregate_id, seq)
    WHERE published_at IS NULL AND failed_at IS NULL AND next_attempt_at IS NOT NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_event_outbox_unexported ON event_outbox (seq)
    WHERE published_at IS NOT NULL AND exported_at IS NULL;

-- tenant-index: queue-scan
CREATE INDEX idx_event_outbox_failed ON event_outbox (seq) WHERE failed_at IS NOT NULL;

-- A project reads and writes only its own events. A writer that never set the project is server
-- code acting across projects: it may insert, as the capture triggers must for every writer, and
-- still reads nothing.
ALTER TABLE event_outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_outbox FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON event_outbox
    USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)))
    WITH CHECK (((project_id = rls_project_id()) OR (COALESCE(current_setting('app.current_project_id'::text, true), ''::text) = ''::text)));

-- Events whose analytics row ClickHouse refused. The rest of their batch is exported, and these
-- are kept for a person to look at.
CREATE TABLE event_export_dead (
    id uuid DEFAULT uuidv7() NOT NULL,
    event_id uuid NOT NULL,
    project_id uuid NOT NULL,
    topic text NOT NULL,
    payload jsonb NOT NULL,
    error text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT event_export_dead_pkey PRIMARY KEY (id),
    CONSTRAINT event_export_dead_event_key UNIQUE (event_id)
);

CREATE INDEX idx_event_export_dead_project ON event_export_dead (project_id, created_at);

ALTER TABLE event_export_dead ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_export_dead FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON event_export_dead
    USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

-- One row. A relay that takes over raises the fence, and a pass of the relay it replaced sees a
-- fence that is no longer its own and writes nothing.
CREATE TABLE event_outbox_relay (
    id boolean DEFAULT true NOT NULL,
    fence bigint DEFAULT 0 NOT NULL,
    CONSTRAINT event_outbox_relay_pkey PRIMARY KEY (id),
    CONSTRAINT event_outbox_relay_single_row CHECK (id)
);

INSERT INTO event_outbox_relay DEFAULT VALUES;

-- Tells the writing session that its transaction owes the relay a wake. The transaction sends
-- no NOTIFY itself, which would make every such commit queue on one database-wide lock: the
-- server sends one after the commit (internal/wake). The relay polls too.
CREATE FUNCTION notify_event_outbox() RETURNS trigger
    LANGUAGE plpgsql
    SET client_min_messages = notice
    AS $$
BEGIN
    IF EXISTS (SELECT 1 FROM inserted) THEN
        RAISE NOTICE USING ERRCODE = 'SW001', MESSAGE = 'strait_outbox';
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER event_outbox_notify AFTER INSERT ON event_outbox
    REFERENCING NEW TABLE AS inserted
    FOR EACH STATEMENT EXECUTE FUNCTION notify_event_outbox();

-- Capture triggers. Payloads hold ids, states and times, never inputs, outputs, errors, tags or
-- secrets; a sink that needs those reads them when it publishes.

-- A run's events are written by the statements that change it, not by triggers.

-- Workflow runs, workflow step runs and event triggers publish when they appear, change status
-- and disappear. Topics are <prefix>.created, <prefix>.state_changed and <prefix>.deleted.

CREATE FUNCTION capture_workflow_run() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, 'workflow_run.state_changed', 'workflow_run', n.id::text,
               jsonb_build_object(
                   'workflow_run_id', n.id, 'workflow_id', n.workflow_id, 'project_id', n.project_id,
                   'state', n.status, 'created_at', n.created_at,
                   'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id,
               CASE TG_OP WHEN 'INSERT' THEN 'workflow_run.created' ELSE 'workflow_run.deleted' END,
               'workflow_run', n.id::text,
               jsonb_build_object(
                   'workflow_run_id', n.id, 'workflow_id', n.workflow_id, 'project_id', n.project_id,
                   'state', n.status, 'created_at', n.created_at,
                   'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER event_capture_insert AFTER INSERT ON workflow_runs
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_run();
CREATE TRIGGER event_capture_update AFTER UPDATE ON workflow_runs
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_run();
CREATE TRIGGER event_capture_delete AFTER DELETE ON workflow_runs
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_run();

CREATE FUNCTION capture_workflow_step_run() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               'workflow_step_run.state_changed', 'workflow_step_run', n.id::text,
               jsonb_build_object(
                   'step_run_id', n.id, 'workflow_run_id', n.workflow_run_id,
                   'workflow_id', w.workflow_id, 'project_id', w.project_id,
                   'step_ref', n.step_ref, 'state', n.status, 'attempt', n.attempt,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        LEFT JOIN workflow_runs w ON w.id = n.workflow_run_id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT COALESCE(w.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
               CASE TG_OP WHEN 'INSERT' THEN 'workflow_step_run.created' ELSE 'workflow_step_run.deleted' END,
               'workflow_step_run', n.id::text,
               jsonb_build_object(
                   'step_run_id', n.id, 'workflow_run_id', n.workflow_run_id,
                   'workflow_id', w.workflow_id, 'project_id', w.project_id,
                   'step_ref', n.step_ref, 'state', n.status, 'attempt', n.attempt,
                   'created_at', n.created_at, 'started_at', n.started_at, 'finished_at', n.finished_at)
        FROM changed n
        LEFT JOIN workflow_runs w ON w.id = n.workflow_run_id;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER event_capture_insert AFTER INSERT ON workflow_step_runs
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_step_run();
CREATE TRIGGER event_capture_update AFTER UPDATE ON workflow_step_runs
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_step_run();
CREATE TRIGGER event_capture_delete AFTER DELETE ON workflow_step_runs
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_workflow_step_run();

CREATE FUNCTION capture_event_trigger() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.environment_id, 'event_trigger.state_changed', 'event_trigger', n.id,
               jsonb_build_object(
                   'event_trigger_id', n.id, 'project_id', n.project_id, 'source_type', n.source_type,
                   'workflow_run_id', n.workflow_run_id, 'job_run_id', n.job_run_id,
                   'state', n.status, 'created_at', n.created_at, 'received_at', n.received_at)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE n.status IS DISTINCT FROM o.status;
    ELSE
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.environment_id,
               CASE TG_OP WHEN 'INSERT' THEN 'event_trigger.created' ELSE 'event_trigger.deleted' END,
               'event_trigger', n.id,
               jsonb_build_object(
                   'event_trigger_id', n.id, 'project_id', n.project_id, 'source_type', n.source_type,
                   'workflow_run_id', n.workflow_run_id, 'job_run_id', n.job_run_id,
                   'state', n.status, 'created_at', n.created_at, 'received_at', n.received_at)
        FROM changed n;
    END IF;
    RETURN NULL;
END;
$$;

CREATE TRIGGER event_capture_insert AFTER INSERT ON event_triggers
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_event_trigger();
CREATE TRIGGER event_capture_update AFTER UPDATE ON event_triggers
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_event_trigger();
CREATE TRIGGER event_capture_delete AFTER DELETE ON event_triggers
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_event_trigger();

-- Cache invalidation. One event per changed row of a table the API and workers cache, carrying
-- the parts of its cache key and the row's cache_version. The relay turns it into the key.
-- The trigger argument is the aggregate type.
CREATE FUNCTION capture_cache_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
    SELECT COALESCE((c.doc->>'project_id')::uuid, '00000000-0000-0000-0000-000000000000'::uuid),
           'cache.' || TG_ARGV[0], TG_ARGV[0],
           COALESCE(c.doc->>'id', c.doc->>'project_id'),
           jsonb_strip_nulls(jsonb_build_object(
               'id', c.doc->>'id', 'project_id', c.doc->>'project_id', 'user_id', c.doc->>'user_id',
               'job_id', c.doc->>'job_id', 'key_hash', c.doc->>'key_hash',
               'version', (c.doc->>'cache_version')::bigint))
    FROM (SELECT to_jsonb(r) AS doc FROM changed r) c;
    RETURN NULL;
END;
$$;

-- An API key's last use is not part of what is cached, so it publishes nothing.
CREATE FUNCTION capture_api_key_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
    SELECT n.project_id, n.environment_id, 'cache.api_key', 'api_key', n.id::text,
           jsonb_build_object(
               'id', n.id, 'project_id', n.project_id, 'key_hash', n.key_hash, 'version', n.cache_version)
    FROM changed n
    JOIN previous o ON o.id = n.id
    WHERE (to_jsonb(n) - 'last_used_at' - 'cache_version') IS DISTINCT FROM (to_jsonb(o) - 'last_used_at' - 'cache_version');
    RETURN NULL;
END;
$$;

CREATE FUNCTION capture_job_dependency_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
    SELECT COALESCE(j.project_id, '00000000-0000-0000-0000-000000000000'::uuid),
           'cache.job_dependency', 'job_dependency', d.id::text,
           jsonb_build_object('id', d.id, 'job_id', d.job_id, 'version', d.cache_version)
    FROM changed d
    LEFT JOIN jobs j ON j.id = d.job_id;
    RETURN NULL;
END;
$$;

CREATE TRIGGER event_capture_insert AFTER INSERT ON api_keys
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('api_key');
CREATE TRIGGER event_capture_update AFTER UPDATE ON api_keys
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_api_key_change();
CREATE TRIGGER event_capture_delete AFTER DELETE ON api_keys
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('api_key');

CREATE TRIGGER event_capture_insert AFTER INSERT ON project_roles
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('project_role');
CREATE TRIGGER event_capture_update AFTER UPDATE ON project_roles
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('project_role');
CREATE TRIGGER event_capture_delete AFTER DELETE ON project_roles
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('project_role');

CREATE TRIGGER event_capture_insert AFTER INSERT ON project_member_roles
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');
CREATE TRIGGER event_capture_update AFTER UPDATE ON project_member_roles
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');
CREATE TRIGGER event_capture_delete AFTER DELETE ON project_member_roles
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');

CREATE TRIGGER event_capture_insert AFTER INSERT ON resource_policies
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');
CREATE TRIGGER event_capture_update AFTER UPDATE ON resource_policies
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');
CREATE TRIGGER event_capture_delete AFTER DELETE ON resource_policies
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');

CREATE TRIGGER event_capture_insert AFTER INSERT ON tag_policies
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');
CREATE TRIGGER event_capture_update AFTER UPDATE ON tag_policies
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');
CREATE TRIGGER event_capture_delete AFTER DELETE ON tag_policies
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('member_permission');

CREATE TRIGGER event_capture_insert AFTER INSERT ON project_settings
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('project_quota');
CREATE TRIGGER event_capture_update AFTER UPDATE ON project_settings
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('project_quota');
CREATE TRIGGER event_capture_delete AFTER DELETE ON project_settings
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('project_quota');

-- Project, environment, secret, connection, and member changes. The event commits with the
-- change and carries ids, names, and states, never a value or an envelope. A secret event
-- names its environment only through environment_id.

CREATE FUNCTION capture_project_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.id, 'project.created', 'project', n.id::text,
               jsonb_strip_nulls(jsonb_build_object('id', n.id, 'org_id', org_ref_of(n.org_id), 'name', n.name, 'slug', n.slug))
        FROM changed n;
        RETURN NULL;
    END IF;
    INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
    SELECT n.id,
           CASE
               WHEN o.deleted_at IS NULL AND n.deleted_at IS NOT NULL THEN 'project.deleted'
               WHEN o.deleted_at IS NOT NULL AND n.deleted_at IS NULL THEN 'project.revived'
               WHEN o.suspended_at IS NULL AND n.suspended_at IS NOT NULL THEN 'project.suspended'
               WHEN o.suspended_at IS NOT NULL AND n.suspended_at IS NULL THEN 'project.resumed'
               ELSE 'project.updated'
           END,
           'project', n.id::text,
           jsonb_strip_nulls(jsonb_build_object('id', n.id, 'org_id', org_ref_of(n.org_id), 'name', n.name, 'slug', n.slug))
    FROM changed n
    JOIN previous o ON o.id = n.id
    WHERE (o.name, o.slug, o.org_id, o.deleted_at, o.suspended_at)
          IS DISTINCT FROM (n.name, n.slug, n.org_id, n.deleted_at, n.suspended_at);
    RETURN NULL;
END;
$$;

CREATE FUNCTION capture_environment_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.id,
               CASE
                   WHEN o.archived_at IS NULL AND n.archived_at IS NOT NULL THEN 'environment.archived'
                   WHEN o.archived_at IS NOT NULL AND n.archived_at IS NULL THEN 'environment.unarchived'
                   ELSE 'environment.updated'
               END,
               'environment', n.id::text,
               jsonb_build_object('id', n.id, 'project_id', n.project_id, 'name', n.name, 'slug', n.slug)
        FROM changed n
        JOIN previous o ON o.id = n.id;
        RETURN NULL;
    END IF;
    INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
    SELECT c.project_id, c.id,
           CASE TG_OP WHEN 'INSERT' THEN 'environment.created' ELSE 'environment.deleted' END,
           'environment', c.id::text,
           jsonb_build_object('id', c.id, 'project_id', c.project_id, 'name', c.name, 'slug', c.slug)
    FROM changed c;
    RETURN NULL;
END;
$$;

CREATE FUNCTION capture_secret_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
    SELECT c.project_id, c.environment_id,
           CASE TG_OP WHEN 'INSERT' THEN 'secret.created' WHEN 'UPDATE' THEN 'secret.updated' ELSE 'secret.deleted' END,
           'secret', c.id::text,
           jsonb_strip_nulls(jsonb_build_object(
               'id', c.id, 'project_id', c.project_id, 'scope_kind', c.scope_kind, 'scope_id', c.scope_id, 'name', c.name))
    FROM changed c;
    RETURN NULL;
END;
$$;

CREATE FUNCTION capture_connection_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
    SELECT c.project_id, c.environment_id,
           CASE
               WHEN TG_OP = 'INSERT' THEN 'connection.created'
               WHEN TG_OP = 'DELETE' THEN 'connection.deleted'
               WHEN c.state = 'revoked' THEN 'connection.revoked'
               WHEN c.state = 'expired' THEN 'connection.expired'
               ELSE 'connection.updated'
           END,
           'connection', c.id::text,
           jsonb_build_object('id', c.id, 'project_id', c.project_id, 'provider', c.provider, 'state', c.state)
    FROM changed c;
    RETURN NULL;
END;
$$;

CREATE FUNCTION capture_member_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
    SELECT c.project_id,
           CASE TG_OP WHEN 'INSERT' THEN 'member.added' WHEN 'UPDATE' THEN 'member.updated' ELSE 'member.removed' END,
           'member', c.id::text,
           jsonb_build_object('user_id', c.user_id, 'project_id', c.project_id, 'role_id', c.role_id)
    FROM changed c;
    RETURN NULL;
END;
$$;

-- A key is created, replaced by rotation, or revoked. The payload never carries its hash.
CREATE FUNCTION capture_api_key_domain_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, n.environment_id, 'api_key.created', 'api_key', n.id::text,
               jsonb_strip_nulls(jsonb_build_object(
                   'id', n.id, 'project_id', n.project_id, 'org_id', n.org_id, 'name', n.name, 'key_prefix', n.key_prefix))
        FROM changed n;
        RETURN NULL;
    END IF;
    INSERT INTO event_outbox (project_id, environment_id, topic, aggregate_type, aggregate_id, payload)
    SELECT n.project_id, n.environment_id,
           CASE WHEN o.revoked_at IS NULL AND n.revoked_at IS NOT NULL THEN 'api_key.revoked' ELSE 'api_key.rotated' END,
           'api_key', n.id::text,
           jsonb_strip_nulls(jsonb_build_object(
               'id', n.id, 'project_id', n.project_id, 'org_id', n.org_id, 'name', n.name, 'key_prefix', n.key_prefix,
               'replaced_by_key_id', n.replaced_by_key_id))
    FROM changed n
    JOIN previous o ON o.id = n.id
    WHERE (o.revoked_at IS NULL AND n.revoked_at IS NOT NULL)
          OR (o.replaced_by_key_id IS NULL AND n.replaced_by_key_id IS NOT NULL);
    RETURN NULL;
END;
$$;

CREATE FUNCTION capture_role_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    IF TG_OP = 'UPDATE' THEN
        INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
        SELECT n.project_id, 'role.updated', 'role', n.id::text,
               jsonb_build_object('id', n.id, 'project_id', n.project_id, 'name', n.name)
        FROM changed n
        JOIN previous o ON o.id = n.id
        WHERE (o.name, o.permissions, o.parent_role_id) IS DISTINCT FROM (n.name, n.permissions, n.parent_role_id);
        RETURN NULL;
    END IF;
    INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
    SELECT c.project_id, CASE TG_OP WHEN 'INSERT' THEN 'role.created' ELSE 'role.deleted' END,
           'role', c.id::text, jsonb_build_object('id', c.id, 'project_id', c.project_id, 'name', c.name)
    FROM changed c;
    RETURN NULL;
END;
$$;

CREATE FUNCTION capture_project_settings_change() RETURNS trigger
    LANGUAGE plpgsql
    AS $$
BEGIN
    INSERT INTO event_outbox (project_id, topic, aggregate_type, aggregate_id, payload)
    SELECT c.project_id, 'project.settings_updated', 'project', c.project_id::text,
           jsonb_build_object('id', c.project_id)
    FROM changed c;
    RETURN NULL;
END;
$$;

CREATE TRIGGER domain_capture_insert AFTER INSERT ON projects
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_project_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON projects
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_project_change();

CREATE TRIGGER domain_capture_insert AFTER INSERT ON environments
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_environment_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON environments
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_environment_change();
CREATE TRIGGER domain_capture_delete AFTER DELETE ON environments
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_environment_change();

CREATE TRIGGER domain_capture_insert AFTER INSERT ON secrets
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_secret_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON secrets
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_secret_change();
CREATE TRIGGER domain_capture_delete AFTER DELETE ON secrets
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_secret_change();

CREATE TRIGGER domain_capture_insert AFTER INSERT ON connections
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_connection_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON connections
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_connection_change();
CREATE TRIGGER domain_capture_delete AFTER DELETE ON connections
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_connection_change();

CREATE TRIGGER domain_capture_insert AFTER INSERT ON project_member_roles
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_member_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON project_member_roles
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_member_change();
CREATE TRIGGER domain_capture_delete AFTER DELETE ON project_member_roles
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_member_change();

CREATE TRIGGER domain_capture_insert AFTER INSERT ON api_keys
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_api_key_domain_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON api_keys
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_api_key_domain_change();

CREATE TRIGGER domain_capture_insert AFTER INSERT ON project_roles
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_role_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON project_roles
    REFERENCING OLD TABLE AS previous NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_role_change();
CREATE TRIGGER domain_capture_delete AFTER DELETE ON project_roles
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_role_change();

CREATE TRIGGER domain_capture_insert AFTER INSERT ON project_settings
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_project_settings_change();
CREATE TRIGGER domain_capture_update AFTER UPDATE ON project_settings
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_project_settings_change();

CREATE TRIGGER event_capture_insert AFTER INSERT ON jobs
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('job');
CREATE TRIGGER event_capture_update AFTER UPDATE ON jobs
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('job');
CREATE TRIGGER event_capture_delete AFTER DELETE ON jobs
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_cache_change('job');

CREATE TRIGGER event_capture_insert AFTER INSERT ON job_dependencies
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_job_dependency_change();
CREATE TRIGGER event_capture_update AFTER UPDATE ON job_dependencies
    REFERENCING NEW TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_job_dependency_change();
CREATE TRIGGER event_capture_delete AFTER DELETE ON job_dependencies
    REFERENCING OLD TABLE AS changed
    FOR EACH STATEMENT EXECUTE FUNCTION capture_job_dependency_change();

-- The purge role writes event_outbox, so its grants come last.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_purge') THEN
        PERFORM record_grant_purge_role('strait_purge');
    END IF;
END $$;

-- The application role owns no table and may create none, so the partitions the server adds and
-- removes while it runs go through these. Each builds the name itself or accepts only a dated one.
CREATE FUNCTION event_outbox_add_partition(p_day date, p_from uuid, p_to uuid) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.event_outbox FOR VALUES FROM (%L) TO (%L) '
        'WITH (fillfactor=50, autovacuum_vacuum_scale_factor=0.02, autovacuum_analyze_scale_factor=0.02)',
        'event_outbox_p' || to_char(p_day, 'YYYYMMDD'), p_from, p_to);
END;
$$;

CREATE FUNCTION enqueue_outbox_history_add_partition(p_month date) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
DECLARE
    first date := date_trunc('month', p_month::timestamp)::date;
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS public.%I PARTITION OF public.enqueue_outbox_history FOR VALUES FROM (%L) TO (%L)',
        'enqueue_outbox_history_p' || to_char(first, 'YYYY_MM'),
        to_char(first, 'YYYY-MM-DD'), to_char(first + interval '1 month', 'YYYY-MM-DD'));
END;
$$;

-- Drops one dated partition of either table. The default partitions are never dropped.
CREATE FUNCTION outbox_drop_partition(p_name text) RETURNS void
    LANGUAGE plpgsql SECURITY DEFINER
    SET search_path = pg_catalog, pg_temp
    AS $$
BEGIN
    IF p_name !~ '^(event_outbox_p[0-9]{8}|enqueue_outbox_history_p[0-9]{4}_[0-9]{2})$' OR NOT EXISTS (
        SELECT 1 FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        WHERE c.relname = p_name AND c.relnamespace = 'public'::regnamespace
          AND i.inhparent IN ('public.event_outbox'::regclass, 'public.enqueue_outbox_history'::regclass)
    ) THEN
        RAISE EXCEPTION 'drop partition: % is not a dated outbox partition', p_name
            USING ERRCODE = 'insufficient_privilege';
    END IF;
    EXECUTE format('DROP TABLE public.%I', p_name);
END;
$$;

REVOKE ALL ON FUNCTION event_outbox_add_partition(date, uuid, uuid),
    enqueue_outbox_history_add_partition(date), outbox_drop_partition(text) FROM PUBLIC;

-- Everything the server needs when it connects as a role that is neither a superuser nor the owner
-- of the tables. The owner runs it after migrating; running it again changes nothing. The default
-- privileges cover the tables and partitions the owner creates later.
CREATE FUNCTION strait_grant_app_role(p_role name) RETURNS void
    LANGUAGE plpgsql
    AS $$
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA public TO %I', p_role);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO %I', p_role);
    EXECUTE format('GRANT USAGE, SELECT, UPDATE ON ALL SEQUENCES IN SCHEMA public TO %I', p_role);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO %I', p_role);
    EXECUTE format('ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO %I', p_role);
    -- The server reads the migration version and never writes it.
    IF to_regclass('public.strait_migrations') IS NOT NULL THEN
        EXECUTE format('REVOKE INSERT, UPDATE, DELETE ON public.strait_migrations FROM %I', p_role);
    END IF;
    -- Index maintenance rebuilds indexes of these two.
    EXECUTE format('GRANT MAINTAIN ON runs, webhook_deliveries TO %I', p_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION event_outbox_add_partition(date, uuid, uuid), '
        'enqueue_outbox_history_add_partition(date), outbox_drop_partition(text) TO %I', p_role);
    PERFORM queue_grant_app_role(p_role);
    PERFORM record_restrict_role(p_role);
END;
$$;
REVOKE ALL ON FUNCTION strait_grant_app_role(name) FROM PUBLIC;

-- The dashboard keeps its sign-in tables in a schema that its own role owns. That role has no
-- grant on any Strait table, and no other role has one on its schema. The owner runs this after
-- migrating; running it again changes nothing. A caller that is not a superuser must be a member
-- of the role.
CREATE FUNCTION strait_setup_dashboard_role(p_role name) RETURNS void
    LANGUAGE plpgsql
    AS $$
DECLARE
    found record;
BEGIN
    CREATE SCHEMA IF NOT EXISTS strait_dashboard;
    EXECUTE format('ALTER SCHEMA strait_dashboard OWNER TO %I', p_role);
    -- A restore into a cluster without the role leaves the tables with the database owner.
    FOR found IN SELECT tablename FROM pg_tables
        WHERE schemaname = 'strait_dashboard' AND tableowner <> p_role
    LOOP
        EXECUTE format('ALTER TABLE strait_dashboard.%I OWNER TO %I', found.tablename, p_role);
    END LOOP;
    -- The dashboard names no schema in its SQL.
    EXECUTE format('ALTER ROLE %I IN DATABASE %I SET search_path = strait_dashboard',
        p_role, current_database());
END;
$$;
REVOKE ALL ON FUNCTION strait_setup_dashboard_role(name) FROM PUBLIC;
