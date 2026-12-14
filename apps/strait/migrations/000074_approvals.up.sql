-- Approvals: who may approve what (routes), the requests that wait for a person (approvals), and the
-- answer given to each (approval_decisions). A waiting approval is a row and nothing else: its
-- expiry and its escalation are rows of timers, written by the statement that creates it.

-- Project codes a decision may carry beside the built-in ones, and whether a person may approve what
-- they asked for. A project with no row has the defaults.
CREATE TABLE approval_settings (
    project_id uuid NOT NULL,
    allow_self_approval boolean DEFAULT false NOT NULL,
    reason_codes text[] DEFAULT '{}'::text[] NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT approval_settings_pkey PRIMARY KEY (project_id)
);

-- A route is archived, never deleted: a waiting approval reads its route to learn that an approver
-- was removed.
CREATE TABLE approval_routes (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    -- Null for a route of every environment of the project.
    environment_id uuid,
    name text NOT NULL,
    -- What the route is for: exactly one of the three.
    tool_id uuid,
    risk_tier text,
    tag text,
    priority integer DEFAULT 0 NOT NULL,
    -- A user id, or role:<role id>.
    approvers text[] NOT NULL,
    escalate_to text[] DEFAULT '{}'::text[] NOT NULL,
    channel_ids uuid[] DEFAULT '{}'::uuid[] NOT NULL,
    timeout_secs integer NOT NULL,
    timeout_outcome text DEFAULT 'reject'::text NOT NULL,
    escalate_after_secs integer,
    archived_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT approval_routes_pkey PRIMARY KEY (id),
    CONSTRAINT approval_routes_selector_check CHECK (num_nonnulls(tool_id, risk_tier, tag) = 1),
    CONSTRAINT approval_routes_risk_tier_check CHECK (risk_tier = ANY (ARRAY['read'::text, 'write'::text, 'critical'::text])),
    CONSTRAINT approval_routes_approvers_check CHECK (cardinality(approvers) > 0),
    CONSTRAINT approval_routes_timeout_secs_check CHECK (timeout_secs > 0),
    CONSTRAINT approval_routes_escalate_after_secs_check CHECK (escalate_after_secs > 0 AND escalate_after_secs < timeout_secs),
    CONSTRAINT approval_routes_timeout_outcome_check CHECK (timeout_outcome = ANY (ARRAY['reject'::text, 'escalate'::text]))
);

CREATE INDEX idx_approval_routes_project ON approval_routes (project_id, id) WHERE archived_at IS NULL;

CREATE TABLE approvals (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    run_id uuid NOT NULL,
    -- What waits for the answer: exactly one of the two.
    action_id uuid,
    pipeline_step_run_id uuid,
    -- Null when no route matched, and for a pipeline step, which names its own approvers.
    route_id uuid,
    state text DEFAULT 'pending'::text NOT NULL,
    -- The route as it was when the approval was asked for.
    approvers text[] NOT NULL,
    escalate_to text[] DEFAULT '{}'::text[] NOT NULL,
    -- The channels that are told. Null for every channel of the environment, empty for none.
    channel_ids uuid[],
    -- What the expiry does. The times are set once, when the approval is asked for, so a route whose
    -- outcome is escalate has its timeout in escalate_at and the end of the extra time in expires_at.
    timeout_outcome text DEFAULT 'reject'::text NOT NULL,
    expires_at timestamp with time zone,
    escalate_at timestamp with time zone,
    escalated_at timestamp with time zone,
    requested_by text,
    on_behalf_of text,
    summary text DEFAULT ''::text NOT NULL,
    -- Why the approval ended. The decision of a person is also a row of approval_decisions.
    reason_code text,
    requested_at timestamp with time zone DEFAULT now() NOT NULL,
    decided_at timestamp with time zone,
    CONSTRAINT approvals_pkey PRIMARY KEY (id),
    CONSTRAINT approvals_subject_check CHECK (num_nonnulls(action_id, pipeline_step_run_id) = 1),
    CONSTRAINT approvals_state_check CHECK (state = ANY (ARRAY['pending'::text, 'approved'::text, 'rejected'::text, 'expired'::text, 'canceled'::text])),
    CONSTRAINT approvals_timeout_outcome_check CHECK (timeout_outcome = ANY (ARRAY['reject'::text, 'approve'::text])),
    CONSTRAINT approvals_escalate_at_check CHECK (escalate_at IS NULL OR escalate_at < expires_at),
    -- A held action never runs because nobody answered.
    CONSTRAINT approvals_action_timeout_check CHECK (action_id IS NULL OR (expires_at IS NOT NULL AND timeout_outcome <> 'approve'::text)),
    CONSTRAINT approvals_decided_check CHECK ((state = 'pending'::text) = (decided_at IS NULL) AND (state = 'pending'::text) = (reason_code IS NULL))
);

-- One approval per held action or step, so a request repeated after a crash finds the first one. A
-- run that ends finds its approvals here too.
CREATE UNIQUE INDEX uq_approvals_subject ON approvals (project_id, run_id, pipeline_step_run_id, action_id) NULLS NOT DISTINCT;
-- The inbox, newest first.
CREATE INDEX idx_approvals_pending ON approvals (project_id, id DESC) WHERE state = 'pending';

CREATE TABLE approval_decisions (
    id uuid DEFAULT uuidv7() NOT NULL,
    project_id uuid NOT NULL,
    environment_id uuid,
    approval_id uuid NOT NULL,
    decided_by text NOT NULL,
    decided_by_type text NOT NULL,
    decision text NOT NULL,
    reason_code text NOT NULL,
    note text DEFAULT ''::text NOT NULL,
    channel text NOT NULL,
    idempotency_key text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT approval_decisions_pkey PRIMARY KEY (id),
    CONSTRAINT approval_decisions_decision_check CHECK (decision = ANY (ARRAY['approve'::text, 'reject'::text]))
);

-- A person counts once per approval.
CREATE UNIQUE INDEX uq_approval_decisions_person ON approval_decisions (project_id, approval_id, decided_by);

ALTER TABLE approval_settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE approval_settings FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON approval_settings USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE approval_routes ENABLE ROW LEVEL SECURITY;
ALTER TABLE approval_routes FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON approval_routes USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE approvals ENABLE ROW LEVEL SECURITY;
ALTER TABLE approvals FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON approvals USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE approval_decisions ENABLE ROW LEVEL SECURITY;
ALTER TABLE approval_decisions FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON approval_decisions USING (((project_id = rls_project_id()) OR rls_platform()));
