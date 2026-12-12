-- Event sources and triggers, webhooks, notifications, and log drains.

CREATE TABLE event_sources (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    name text NOT NULL,
    description text DEFAULT ''::text NOT NULL,
    schema jsonb,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    signature_header text,
    signature_algorithm text,
    signature_secret_enc bytea
);

CREATE TABLE event_subscriptions (
    id uuid DEFAULT uuidv7() NOT NULL,
    source_id uuid NOT NULL,
    target_type text NOT NULL,
    target_id uuid NOT NULL,
    filter_expr jsonb,
    enabled boolean DEFAULT true NOT NULL,
    created_by text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL
);

-- Every event a source accepted, stored once. outcomes records what each
-- subscription did with it.
CREATE TABLE events (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    source_id uuid NOT NULL,
    dedupe_key text,
    payload jsonb,
    outcomes jsonb DEFAULT '[]'::jsonb NOT NULL,
    received_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE event_triggers (
    id text NOT NULL,
    event_key text NOT NULL,
    project_id uuid NOT NULL,
    source_type text NOT NULL,
    trigger_type text DEFAULT 'event'::text NOT NULL,
    workflow_run_id uuid,
    workflow_step_run_id uuid,
    job_run_id uuid,
    status text DEFAULT 'waiting'::text NOT NULL,
    request_payload jsonb,
    response_payload jsonb,
    timeout_secs integer DEFAULT 3600 NOT NULL,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    received_at timestamp with time zone,
    expires_at timestamp with time zone NOT NULL,
    error text,
    notify_url text,
    notify_status text DEFAULT ''::text NOT NULL,
    event_emit_key text,
    sent_by text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    environment_id uuid
);

CREATE TABLE log_drains (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    name text NOT NULL,
    drain_type text DEFAULT 'http'::text NOT NULL,
    endpoint_url text NOT NULL,
    auth_type text DEFAULT 'none'::text NOT NULL,
    auth_config jsonb DEFAULT '{}'::jsonb NOT NULL,
    level_filter text[] DEFAULT '{}'::text[] NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE notification_channels (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    channel_type text NOT NULL,
    name text NOT NULL,
    config bytea NOT NULL,
    enabled boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT notification_channels_channel_type_check CHECK ((channel_type = ANY (ARRAY['slack'::text, 'discord'::text, 'webhook'::text, 'email'::text])))
);

CREATE TABLE notification_deliveries (
    id uuid DEFAULT uuidv7() NOT NULL,
    channel_id uuid NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    event_type text NOT NULL,
    payload jsonb DEFAULT '{}'::jsonb NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    max_attempts integer DEFAULT 3 NOT NULL,
    last_error text,
    next_retry_at timestamp with time zone,
    delivered_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    claim_token text,
    lease_expires_at timestamp with time zone,
    dedupe_key text
);

CREATE TABLE webhook_deliveries (
    id uuid DEFAULT uuidv7() NOT NULL,
    run_id uuid,
    job_id uuid,
    webhook_url text NOT NULL,
    status text DEFAULT 'pending'::text NOT NULL,
    attempts integer DEFAULT 0 NOT NULL,
    max_attempts integer DEFAULT 3 NOT NULL,
    last_status_code integer,
    last_error text,
    next_retry_at timestamp with time zone,
    delivered_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    event_trigger_id text,
    workflow_run_id uuid,
    subscription_id uuid,
    webhook_secret text,
    webhook_secret_prev text,
    payload jsonb,
    event_type text,
    payload_size_bytes integer DEFAULT 0 NOT NULL,
    last_response_body text,
    response_time_ms integer,
    sequence integer DEFAULT 0 NOT NULL,
    last_attempt_at timestamp with time zone,
    webhook_retry_policy text,
    project_id uuid NOT NULL,
    environment_id uuid,
    claim_token text,
    lease_expires_at timestamp with time zone,
    dedupe_key text
)
WITH (autovacuum_vacuum_scale_factor='0.02', autovacuum_analyze_scale_factor='0.01', autovacuum_vacuum_cost_delay='5', fillfactor='85');

CREATE TABLE webhook_subscriptions (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    webhook_url text NOT NULL,
    event_types text[] DEFAULT '{}'::text[] NOT NULL,
    secret text NOT NULL,
    active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    previous_secret text,
    secret_grace_expires_at timestamp with time zone
);

ALTER TABLE ONLY event_sources
    ADD CONSTRAINT event_sources_pkey PRIMARY KEY (id);

ALTER TABLE ONLY event_sources
    ADD CONSTRAINT event_sources_project_id_name_key UNIQUE (project_id, name);

ALTER TABLE ONLY event_subscriptions
    ADD CONSTRAINT event_subscriptions_pkey PRIMARY KEY (id);

ALTER TABLE ONLY event_subscriptions
    ADD CONSTRAINT event_subscriptions_source_id_target_type_target_id_key UNIQUE (source_id, target_type, target_id);

ALTER TABLE ONLY event_triggers
    ADD CONSTRAINT event_triggers_pkey PRIMARY KEY (id);

ALTER TABLE ONLY log_drains
    ADD CONSTRAINT log_drains_pkey PRIMARY KEY (id);

ALTER TABLE ONLY notification_channels
    ADD CONSTRAINT notification_channels_pkey PRIMARY KEY (id);

ALTER TABLE ONLY notification_deliveries
    ADD CONSTRAINT notification_deliveries_pkey PRIMARY KEY (id);

ALTER TABLE ONLY webhook_deliveries
    ADD CONSTRAINT webhook_deliveries_pkey PRIMARY KEY (id);

ALTER TABLE ONLY webhook_subscriptions
    ADD CONSTRAINT webhook_subscriptions_pkey PRIMARY KEY (id);

CREATE INDEX idx_event_sources_project ON event_sources USING btree (project_id, enabled);

ALTER TABLE ONLY events
    ADD CONSTRAINT events_pkey PRIMARY KEY (id);

CREATE UNIQUE INDEX idx_events_dedupe ON events USING btree (project_id, source_id, dedupe_key) WHERE dedupe_key IS NOT NULL;

CREATE INDEX idx_events_source ON events USING btree (project_id, source_id, id DESC);

CREATE INDEX idx_events_received ON events USING btree (project_id, received_at);

CREATE INDEX idx_event_subscriptions_source ON event_subscriptions USING btree (source_id, enabled);

CREATE INDEX idx_event_subscriptions_target ON event_subscriptions USING btree (target_type, target_id);

CREATE INDEX idx_event_triggers_event_key_prefix ON event_triggers USING btree (event_key text_pattern_ops);

CREATE INDEX idx_event_triggers_job_run ON event_triggers USING btree (job_run_id) WHERE (job_run_id IS NOT NULL);

-- The waits a run still holds open. A run that fans out or loops ends up with most of the waits
-- of the table, nearly all of them ended; the move of that run reads the open ones only.
CREATE INDEX idx_event_triggers_job_run_waiting ON event_triggers USING btree (job_run_id) WHERE (job_run_id IS NOT NULL AND status = 'waiting'::text);

CREATE INDEX idx_event_triggers_project ON event_triggers USING btree (project_id, status);

CREATE INDEX idx_event_triggers_project_env_status ON event_triggers USING btree (project_id, environment_id, status);

CREATE UNIQUE INDEX idx_event_triggers_project_event_key_unique ON event_triggers USING btree (project_id, event_key);

CREATE INDEX idx_event_triggers_reconcile ON event_triggers USING btree (status, source_type, received_at) WHERE (status = 'received'::text);

CREATE INDEX idx_event_triggers_status_expires ON event_triggers USING btree (status, expires_at) WHERE ((status = 'waiting'::text) AND (expires_at IS NOT NULL));

CREATE INDEX idx_event_triggers_step_run ON event_triggers USING btree (workflow_step_run_id) WHERE (workflow_step_run_id IS NOT NULL);

CREATE INDEX idx_event_triggers_workflow_run ON event_triggers USING btree (workflow_run_id, status) WHERE (status = 'waiting'::text);

CREATE INDEX idx_log_drains_enabled_created ON log_drains USING btree (created_at DESC) WHERE (enabled = true);

CREATE INDEX idx_log_drains_project ON log_drains USING btree (project_id, environment_id, enabled);

CREATE INDEX idx_notification_channels_project ON notification_channels USING btree (project_id, environment_id, enabled);

CREATE UNIQUE INDEX idx_notification_deliveries_dedupe_key ON notification_deliveries USING btree (dedupe_key) WHERE ((dedupe_key IS NOT NULL) AND (dedupe_key <> ''::text));

CREATE INDEX idx_notification_deliveries_pending ON notification_deliveries USING btree (status, next_retry_at) WHERE (status = 'pending'::text);

CREATE INDEX idx_notification_deliveries_processing_lease ON notification_deliveries USING btree (status, lease_expires_at) WHERE (status = 'processing'::text);

CREATE INDEX idx_webhook_deliveries_claim_lease ON webhook_deliveries USING btree (lease_expires_at) WHERE (claim_token IS NOT NULL);

CREATE UNIQUE INDEX idx_webhook_deliveries_dedupe_key ON webhook_deliveries USING btree (dedupe_key) WHERE ((dedupe_key IS NOT NULL) AND (dedupe_key <> ''::text));

CREATE INDEX idx_webhook_deliveries_job_id ON webhook_deliveries USING btree (job_id);

CREATE INDEX idx_webhook_deliveries_pending ON webhook_deliveries USING btree (next_retry_at) WHERE ((status = 'pending'::text) AND (next_retry_at IS NOT NULL));

CREATE INDEX idx_webhook_deliveries_pending_claim ON webhook_deliveries USING btree (next_retry_at, created_at) WHERE ((status = 'pending'::text) AND (next_retry_at IS NOT NULL));

CREATE INDEX idx_webhook_deliveries_pending_retry ON webhook_deliveries USING btree (next_retry_at) WHERE ((status = 'pending'::text) AND (next_retry_at IS NOT NULL));

CREATE INDEX idx_webhook_deliveries_project_created ON webhook_deliveries USING btree (project_id, created_at DESC);

CREATE INDEX idx_webhook_deliveries_environment ON webhook_deliveries USING btree (project_id, environment_id, created_at DESC) WHERE (environment_id IS NOT NULL);

CREATE INDEX idx_webhook_deliveries_queue ON webhook_deliveries USING btree (next_retry_at) WHERE (status = 'pending'::text);

CREATE INDEX idx_webhook_deliveries_run_id ON webhook_deliveries USING btree (run_id);

CREATE INDEX idx_webhook_deliveries_run_seq ON webhook_deliveries USING btree (run_id, sequence) WHERE (run_id IS NOT NULL);

CREATE INDEX idx_webhook_deliveries_status ON webhook_deliveries USING btree (status) WHERE (status = ANY (ARRAY['pending'::text, 'failed'::text]));

CREATE INDEX idx_webhook_deliveries_status_created ON webhook_deliveries USING btree (status, created_at);

CREATE INDEX idx_webhook_deliveries_subscription_id ON webhook_deliveries USING btree (subscription_id) WHERE (subscription_id IS NOT NULL);

CREATE INDEX idx_webhook_deliveries_url_dead ON webhook_deliveries USING btree (webhook_url, created_at) WHERE (status = 'dead'::text);

CREATE INDEX idx_webhook_subscriptions_project_active ON webhook_subscriptions USING btree (project_id, environment_id, created_at DESC) WHERE (active = true);

CREATE UNIQUE INDEX idx_webhook_subscriptions_url_unique_active ON webhook_subscriptions USING btree (project_id, webhook_url) WHERE (active = true);

ALTER TABLE ONLY event_subscriptions
    ADD CONSTRAINT event_subscriptions_source_id_fkey FOREIGN KEY (source_id) REFERENCES event_sources(id) ON DELETE CASCADE;

ALTER TABLE ONLY notification_deliveries
    ADD CONSTRAINT notification_deliveries_channel_id_fkey FOREIGN KEY (channel_id) REFERENCES notification_channels(id) ON DELETE CASCADE;

ALTER TABLE ONLY log_drains
    ADD CONSTRAINT log_drains_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id) ON DELETE CASCADE;

ALTER TABLE ONLY notification_channels
    ADD CONSTRAINT notification_channels_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id) ON DELETE CASCADE;

ALTER TABLE ONLY webhook_subscriptions
    ADD CONSTRAINT webhook_subscriptions_environment_fkey FOREIGN KEY (project_id, environment_id) REFERENCES environments(project_id, id) ON DELETE CASCADE;

-- safety-ok: webhook delivery keeps its keys until P6 rebuilds it without any
ALTER TABLE ONLY webhook_deliveries
    ADD CONSTRAINT webhook_deliveries_event_trigger_id_fkey FOREIGN KEY (event_trigger_id) REFERENCES event_triggers(id) ON DELETE CASCADE;

-- safety-ok: webhook delivery keeps its keys until P6 rebuilds it without any
ALTER TABLE ONLY webhook_deliveries
    ADD CONSTRAINT webhook_deliveries_workflow_run_id_fkey FOREIGN KEY (workflow_run_id) REFERENCES workflow_runs(id) ON DELETE SET NULL;
