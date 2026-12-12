-- Recreates the billing tables and project_quotas.plan_tier as they were before
-- 000347. Row data is not restored: the billing tables carried Stripe state that the
-- server no longer owns, and anomaly thresholds are not copied back.

CREATE TABLE IF NOT EXISTS contract_reminder_sends (
    org_id text NOT NULL,
    contract_end_date date NOT NULL,
    reminder_window_days integer NOT NULL,
    sent_at timestamp with time zone DEFAULT now() NOT NULL
);

CREATE TABLE IF NOT EXISTS enterprise_contracts (
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    org_id text NOT NULL,
    enterprise_tier text NOT NULL,
    annual_commitment_cents bigint NOT NULL,
    overage_discount_pct integer DEFAULT 0 NOT NULL,
    contract_start_date timestamp with time zone NOT NULL,
    contract_end_date timestamp with time zone NOT NULL,
    auto_renew boolean DEFAULT true NOT NULL,
    billing_cadence text DEFAULT 'annual'::text NOT NULL,
    stripe_subscription_id text,
    notes text DEFAULT ''::text NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    CONSTRAINT enterprise_contracts_billing_cadence_check CHECK ((billing_cadence = ANY (ARRAY['annual'::text, 'quarterly'::text]))),
    CONSTRAINT enterprise_contracts_enterprise_tier_check CHECK ((enterprise_tier = ANY (ARRAY['enterprise_starter'::text, 'enterprise_growth'::text, 'enterprise_large'::text])))
);

CREATE TABLE IF NOT EXISTS organization_addons (
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    org_id text NOT NULL,
    addon_type text NOT NULL,
    quantity integer DEFAULT 1 NOT NULL,
    stripe_subscription_id text,
    active boolean DEFAULT true NOT NULL,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    expires_at timestamp with time zone,
    stripe_lookup_key text,
    CONSTRAINT organization_addons_addon_type_check CHECK ((addon_type = ANY (ARRAY['concurrency_100'::text, 'log_drain_10gb'::text, 'history_30d'::text, 'compliance_archive'::text, 'dedicated_workers'::text, 'environments_5'::text])))
);

CREATE TABLE IF NOT EXISTS organization_subscriptions (
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    org_id text NOT NULL,
    plan_tier text DEFAULT 'free'::text NOT NULL,
    stripe_subscription_id text,
    stripe_customer_id text,
    status text DEFAULT 'active'::text NOT NULL,
    current_period_start timestamp with time zone,
    current_period_end timestamp with time zone,
    spending_limit_microusd bigint DEFAULT '-1'::integer,
    limit_action text DEFAULT 'reject'::text,
    canceled_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now() NOT NULL,
    updated_at timestamp with time zone DEFAULT now() NOT NULL,
    pending_plan_tier text,
    anomaly_threshold_warning double precision DEFAULT 3.0,
    anomaly_threshold_critical double precision DEFAULT 10.0,
    grace_period_end timestamp with time zone,
    payment_status text DEFAULT 'ok'::text NOT NULL,
    override_daily_run_limit integer,
    override_concurrent_run_limit integer,
    enforcement_mode text DEFAULT 'enforce'::text NOT NULL,
    monthly_usage_email boolean DEFAULT false NOT NULL,
    add_ons jsonb DEFAULT '{}'::jsonb NOT NULL,
    stripe_lookup_key text,
    entitlements jsonb DEFAULT '{}'::jsonb NOT NULL,
    cap_warning_dispatched_at timestamp with time zone,
    cap_reached_dispatched_at timestamp with time zone,
    cap_disabled_dispatched_at timestamp with time zone,
    overage_disabled_dispatched_at timestamp with time zone,
    dunning_step smallint,
    dunning_entered_at timestamp with time zone,
    dunning_last_tick_at timestamp with time zone,
    dunning_resolved_at timestamp with time zone,
    cache_version bigint DEFAULT 1 NOT NULL,
    overage_disabled boolean DEFAULT false,
    CONSTRAINT organization_subscriptions_cache_version_nn CHECK ((cache_version IS NOT NULL)),
    CONSTRAINT organization_subscriptions_pending_plan_tier_check CHECK (((pending_plan_tier IS NULL) OR (pending_plan_tier = ANY (ARRAY['free'::text, 'starter'::text, 'pro'::text, 'scale'::text, 'business'::text, 'enterprise'::text])))),
    CONSTRAINT organization_subscriptions_plan_tier_check CHECK ((plan_tier = ANY (ARRAY['free'::text, 'starter'::text, 'pro'::text, 'scale'::text, 'business'::text, 'enterprise'::text])))
);

COMMENT ON COLUMN organization_subscriptions.add_ons IS 'Legacy subscription add-ons payload retained for backward compatibility. Launch add-ons live in organization_addons and this JSONB column is not applied to entitlements.';

COMMENT ON COLUMN organization_subscriptions.cap_warning_dispatched_at IS 'Timestamp at which billing.cap_warning was first dispatched in the current billing period. NULL means not yet dispatched. Reset on current_period_start rollover.';

COMMENT ON COLUMN organization_subscriptions.cap_reached_dispatched_at IS 'Timestamp at which billing.cap_reached was first dispatched in the current billing period. NULL means not yet dispatched.';

COMMENT ON COLUMN organization_subscriptions.cap_disabled_dispatched_at IS 'Timestamp at which billing.cap_disabled was first dispatched in the current billing period. NULL means not yet dispatched.';

COMMENT ON COLUMN organization_subscriptions.overage_disabled_dispatched_at IS 'Timestamp at which billing.overage_disabled was first dispatched in the current billing period. NULL means not yet dispatched.';

COMMENT ON COLUMN organization_subscriptions.dunning_step IS 'Dunning progression step. NULL=not in dunning, 1=Day 0 entry, 2=Day 3, 3=Day 7, 4=Day 14 (restricted), 5=Day 44 (final warning), 6=Day 74 (suspended). Only meaningful for rows where dunning_entered_at IS NOT NULL.';

COMMENT ON COLUMN organization_subscriptions.dunning_entered_at IS 'Timestamp at which the current dunning cycle started. NULL when not in dunning.';

COMMENT ON COLUMN organization_subscriptions.dunning_last_tick_at IS 'Timestamp at which the Dunner last processed this row. Drives the 24h per-row cooldown.';

COMMENT ON COLUMN organization_subscriptions.dunning_resolved_at IS 'Timestamp at which the dunning cycle was resolved (e.g. invoice.paid). NULL for active cycles.';

COMMENT ON COLUMN organization_subscriptions.overage_disabled IS 'When true, orgs are hard-capped at their included monthly run allowance instead of entering metered overage.';

CREATE TABLE IF NOT EXISTS processed_webhook_messages (
    msg_id text NOT NULL,
    processed_at timestamp with time zone DEFAULT now() NOT NULL,
    status text DEFAULT 'processed'::text,
    CONSTRAINT processed_webhook_messages_status_check CHECK ((status = ANY (ARRAY['processing'::text, 'processed'::text])))
);

CREATE TABLE IF NOT EXISTS referrals (
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    referrer_org_id text NOT NULL,
    referral_code text NOT NULL,
    referred_email text,
    referred_org_id text,
    status text DEFAULT 'pending'::text NOT NULL,
    credit_microusd bigint DEFAULT 10000000,
    activated_at timestamp with time zone,
    created_at timestamp with time zone DEFAULT now(),
    expires_at timestamp with time zone
);

CREATE TABLE IF NOT EXISTS sent_usage_reports (
    id text DEFAULT (gen_random_uuid())::text NOT NULL,
    org_id text NOT NULL,
    period_end date NOT NULL,
    sent_at timestamp with time zone DEFAULT now(),
    send_status text DEFAULT 'sent'::text,
    claimed_at timestamp with time zone,
    CONSTRAINT sent_usage_reports_send_status_check CHECK ((send_status = ANY (ARRAY['claimed'::text, 'sent'::text])))
);

CREATE TABLE IF NOT EXISTS sla_credits (
    id uuid NOT NULL,
    org_id text NOT NULL,
    period_start timestamp with time zone NOT NULL,
    period_end timestamp with time zone NOT NULL,
    uptime_pct numeric(6,4) NOT NULL,
    target_pct numeric(6,4) NOT NULL,
    credit_pct smallint NOT NULL,
    credit_microusd bigint NOT NULL,
    stripe_credit_note_id text,
    issued_at timestamp with time zone DEFAULT now() NOT NULL,
    webhook_dispatched_at timestamp with time zone
);

ALTER TABLE contract_reminder_sends
    ADD CONSTRAINT contract_reminder_sends_pkey PRIMARY KEY (org_id, contract_end_date, reminder_window_days);

ALTER TABLE enterprise_contracts
    ADD CONSTRAINT enterprise_contracts_org_id_key UNIQUE (org_id);

ALTER TABLE enterprise_contracts
    ADD CONSTRAINT enterprise_contracts_pkey PRIMARY KEY (id);

ALTER TABLE organization_addons
    ADD CONSTRAINT organization_addons_pkey PRIMARY KEY (id);

ALTER TABLE organization_subscriptions
    ADD CONSTRAINT organization_subscriptions_org_id_key UNIQUE (org_id);

ALTER TABLE organization_subscriptions
    ADD CONSTRAINT organization_subscriptions_pkey PRIMARY KEY (id);

ALTER TABLE processed_webhook_messages
    ADD CONSTRAINT processed_webhook_messages_pkey PRIMARY KEY (msg_id);

ALTER TABLE referrals
    ADD CONSTRAINT referrals_pkey PRIMARY KEY (id);

ALTER TABLE referrals
    ADD CONSTRAINT referrals_referral_code_key UNIQUE (referral_code);

ALTER TABLE sent_usage_reports
    ADD CONSTRAINT sent_usage_reports_org_id_period_end_key UNIQUE (org_id, period_end);

ALTER TABLE sent_usage_reports
    ADD CONSTRAINT sent_usage_reports_pkey PRIMARY KEY (id);

ALTER TABLE sla_credits
    ADD CONSTRAINT sla_credits_org_id_period_start_period_end_key UNIQUE (org_id, period_start, period_end);

ALTER TABLE sla_credits
    ADD CONSTRAINT sla_credits_pkey PRIMARY KEY (id);

CREATE INDEX IF NOT EXISTS idx_enterprise_contracts_end ON enterprise_contracts USING btree (contract_end_date);

CREATE INDEX IF NOT EXISTS idx_enterprise_contracts_org ON enterprise_contracts USING btree (org_id);

CREATE INDEX IF NOT EXISTS idx_org_addons_org_id ON organization_addons USING btree (org_id) WHERE (active = true);

CREATE INDEX IF NOT EXISTS idx_org_addons_stripe_lookup_key ON organization_addons USING btree (stripe_lookup_key) WHERE ((stripe_lookup_key IS NOT NULL) AND (active = true));

CREATE UNIQUE INDEX IF NOT EXISTS idx_org_addons_unique ON organization_addons USING btree (org_id, addon_type, stripe_subscription_id) WHERE (active = true);

CREATE INDEX IF NOT EXISTS idx_org_subscriptions_dunning_active ON organization_subscriptions USING btree (dunning_entered_at) WHERE ((dunning_entered_at IS NOT NULL) AND (dunning_resolved_at IS NULL));

CREATE UNIQUE INDEX IF NOT EXISTS idx_org_subscriptions_stripe_cust_id ON organization_subscriptions USING btree (stripe_customer_id) WHERE (stripe_customer_id IS NOT NULL);

CREATE INDEX IF NOT EXISTS idx_org_subscriptions_stripe_lookup_key ON organization_subscriptions USING btree (stripe_lookup_key) WHERE (stripe_lookup_key IS NOT NULL);

CREATE UNIQUE INDEX IF NOT EXISTS idx_org_subscriptions_stripe_sub_id ON organization_subscriptions USING btree (stripe_subscription_id) WHERE (stripe_subscription_id IS NOT NULL);

CREATE INDEX IF NOT EXISTS idx_processed_webhook_messages_status_ttl ON processed_webhook_messages USING btree (status, processed_at);

CREATE INDEX IF NOT EXISTS idx_processed_webhook_messages_ttl ON processed_webhook_messages USING btree (processed_at);

CREATE UNIQUE INDEX IF NOT EXISTS idx_referrals_referred_email_activated ON referrals USING btree (referred_email) WHERE (status = 'activated'::text);

CREATE INDEX IF NOT EXISTS idx_sent_usage_reports_claimed ON sent_usage_reports USING btree (period_end, claimed_at) WHERE (send_status = 'claimed'::text);

CREATE INDEX IF NOT EXISTS idx_sent_usage_reports_org_id ON sent_usage_reports USING btree (org_id);

CREATE INDEX IF NOT EXISTS idx_sla_credits_org_period ON sla_credits USING btree (org_id, period_start DESC);

CREATE INDEX IF NOT EXISTS idx_sla_credits_pending_webhook_dispatch ON sla_credits USING btree (org_id, period_start) WHERE (webhook_dispatched_at IS NULL);

CREATE TRIGGER cache_version_bump BEFORE UPDATE ON organization_subscriptions FOR EACH ROW EXECUTE FUNCTION bump_cache_version();

ALTER TABLE project_quotas ADD COLUMN IF NOT EXISTS plan_tier TEXT DEFAULT 'free';
ALTER TABLE project_quotas ADD CONSTRAINT project_quotas_plan_tier_check
    CHECK (plan_tier IS NULL OR plan_tier = ANY (ARRAY['free'::text, 'starter'::text, 'pro'::text, 'scale'::text, 'business'::text, 'enterprise'::text]));

-- safety-ok: anomaly_settings is created by the matching up migration; its rows are
-- derived data that the up migration copied out of organization_subscriptions.
DROP TABLE IF EXISTS anomaly_settings;
