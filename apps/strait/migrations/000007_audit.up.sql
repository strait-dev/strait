-- The audit chain, its signing keys, checkpoints, and dead letter table.

CREATE TABLE audit_chain_checkpoints (
    project_id uuid NOT NULL,
    last_verified_event_id uuid NOT NULL,
    last_verified_at timestamp with time zone NOT NULL
);

CREATE TABLE audit_events (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    actor_id text,
    actor_type text,
    action text NOT NULL,
    resource_type text NOT NULL,
    resource_id text,
    details jsonb DEFAULT '{}'::jsonb NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    changes jsonb,
    ip_address text,
    user_agent text,
    signature text DEFAULT ''::text NOT NULL,
    previous_hash text DEFAULT ''::text NOT NULL,
    remote_ip text DEFAULT ''::text NOT NULL,
    request_id text DEFAULT ''::text NOT NULL,
    trace_id text DEFAULT ''::text NOT NULL,
    schema_version smallint DEFAULT 1 NOT NULL,
    is_anchor boolean DEFAULT false NOT NULL,
    rotation_epoch integer DEFAULT 0 NOT NULL,
    shard_id text DEFAULT ''::text NOT NULL
);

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

ALTER TABLE ONLY audit_chain_checkpoints
    ADD CONSTRAINT audit_chain_checkpoints_pkey PRIMARY KEY (project_id);

ALTER TABLE ONLY audit_events_deadletter
    ADD CONSTRAINT audit_events_deadletter_pkey PRIMARY KEY (id);

ALTER TABLE ONLY audit_events
    ADD CONSTRAINT audit_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY audit_signing_keys
    ADD CONSTRAINT audit_signing_keys_pkey PRIMARY KEY (project_id, rotation_epoch);

CREATE INDEX idx_audit_events_actor_created_at ON audit_events USING btree (actor_id, created_at DESC);

CREATE UNIQUE INDEX idx_audit_events_anchor_unique ON audit_events USING btree (project_id, shard_id, rotation_epoch, action) WHERE (is_anchor = true);

CREATE INDEX idx_audit_events_deadletter_project_created ON audit_events_deadletter USING btree (project_id, created_at);

CREATE INDEX idx_audit_events_deadletter_project_queued ON audit_events_deadletter USING btree (project_id, queued_at);

CREATE INDEX idx_audit_events_details_gin ON audit_events USING gin (details jsonb_path_ops);

CREATE INDEX idx_audit_events_project_created_at ON audit_events USING btree (project_id, created_at DESC);

CREATE INDEX idx_audit_events_project_epoch_created ON audit_events USING btree (project_id, rotation_epoch, created_at DESC);

CREATE INDEX idx_audit_events_project_integrity ON audit_events USING btree (project_id, created_at);

CREATE INDEX idx_audit_events_request_id ON audit_events USING btree (request_id) WHERE (request_id <> ''::text);

CREATE INDEX idx_audit_events_resource_created_at ON audit_events USING btree (resource_type, resource_id, created_at DESC);

CREATE INDEX idx_audit_events_shard_chain ON audit_events USING btree (project_id, shard_id, rotation_epoch DESC, created_at DESC, id DESC) WHERE (shard_id <> ''::text);

-- The application role may read and append audit events and set only the chain signature, so a
-- compromised application process cannot rewrite or delete history. Deletes belong to the owner
-- role that runs retention. Installs without the strait_app role get no restriction.
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'strait_app') THEN
        REVOKE UPDATE, DELETE ON audit_events FROM strait_app;
        GRANT INSERT, SELECT ON audit_events TO strait_app;
        GRANT UPDATE (signature) ON audit_events TO strait_app;
    END IF;
END $$;
