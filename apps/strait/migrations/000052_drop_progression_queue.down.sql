CREATE SEQUENCE workflow_progression_events_id_seq
    START WITH 1
    INCREMENT BY 1
    NO MINVALUE
    NO MAXVALUE
    CACHE 1;

CREATE TABLE workflow_progression_event_claims (
    event_id bigint NOT NULL,
    locked_at timestamp with time zone DEFAULT now() NOT NULL,
    attempts integer DEFAULT 1 NOT NULL
);

CREATE TABLE workflow_progression_event_processed (
    event_id bigint NOT NULL,
    processed_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE workflow_progression_events (
    id bigint NOT NULL,
    workflow_run_id uuid NOT NULL,
    step_run_id uuid NOT NULL,
    step_ref text NOT NULL,
    status text NOT NULL,
    locked_at timestamp with time zone,
    processed_at timestamp with time zone,
    attempts integer DEFAULT 0 NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL
);

ALTER SEQUENCE workflow_progression_events_id_seq OWNED BY workflow_progression_events.id;

ALTER TABLE ONLY workflow_progression_events ALTER COLUMN id SET DEFAULT nextval('workflow_progression_events_id_seq'::regclass);

ALTER TABLE ONLY workflow_progression_event_claims
    ADD CONSTRAINT workflow_progression_event_claims_pkey PRIMARY KEY (event_id);

ALTER TABLE ONLY workflow_progression_event_processed
    ADD CONSTRAINT workflow_progression_event_processed_pkey PRIMARY KEY (event_id);

ALTER TABLE ONLY workflow_progression_events
    ADD CONSTRAINT workflow_progression_events_pkey PRIMARY KEY (id);

ALTER TABLE ONLY workflow_progression_events
    ADD CONSTRAINT workflow_progression_events_step_run_id_status_key UNIQUE (step_run_id, status);

CREATE INDEX idx_workflow_progression_event_processed_cleanup ON workflow_progression_event_processed USING btree (processed_at, event_id);

CREATE INDEX idx_workflow_progression_events_claim ON workflow_progression_events USING btree (created_at) WHERE (processed_at IS NULL);

CREATE INDEX idx_workflow_progression_events_processed_cleanup ON workflow_progression_events USING btree (processed_at, id) WHERE (processed_at IS NOT NULL);

ALTER TABLE ONLY workflow_progression_event_claims
    ADD CONSTRAINT workflow_progression_event_claims_event_id_fkey FOREIGN KEY (event_id) REFERENCES workflow_progression_events(id) ON DELETE CASCADE;

ALTER TABLE ONLY workflow_progression_event_processed
    ADD CONSTRAINT workflow_progression_event_processed_event_id_fkey FOREIGN KEY (event_id) REFERENCES workflow_progression_events(id) ON DELETE CASCADE;
