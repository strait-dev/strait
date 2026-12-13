-- Per-organization anomaly thresholds used to live on organization_subscriptions.
-- The subscription table is dropped below, so the two thresholds move to their own
-- table first. Only rows that differ from the defaults and satisfy the table's check
-- are carried over; any other row falls back to the defaults.
CREATE TABLE IF NOT EXISTS anomaly_settings (
    org_id TEXT PRIMARY KEY,
    warning_threshold DOUBLE PRECISION NOT NULL DEFAULT 3.0,
    critical_threshold DOUBLE PRECISION NOT NULL DEFAULT 10.0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT anomaly_settings_thresholds_check CHECK (warning_threshold > 0 AND critical_threshold >= warning_threshold)
);

INSERT INTO anomaly_settings (org_id, warning_threshold, critical_threshold)
SELECT org_id,
       COALESCE(anomaly_threshold_warning, 3.0),
       COALESCE(anomaly_threshold_critical, 10.0)
FROM organization_subscriptions
WHERE (COALESCE(anomaly_threshold_warning, 3.0) <> 3.0
       OR COALESCE(anomaly_threshold_critical, 10.0) <> 10.0)
  AND COALESCE(anomaly_threshold_warning, 3.0) > 0
  AND COALESCE(anomaly_threshold_critical, 10.0) >= COALESCE(anomaly_threshold_warning, 3.0)
ON CONFLICT (org_id) DO NOTHING;

-- safety-ok: the Go server no longer reads or writes the billing, plan, contract,
-- referral, and Stripe webhook tables (Strait v2 removes billing from the server).
-- Children and standalone tables first, then organization_subscriptions. No foreign
-- keys reference these tables; DROP without CASCADE fails loudly if one appears.
DROP TABLE IF EXISTS contract_reminder_sends;
-- safety-ok: see above.
DROP TABLE IF EXISTS sla_credits;
-- safety-ok: see above.
DROP TABLE IF EXISTS enterprise_contracts;
-- safety-ok: see above.
DROP TABLE IF EXISTS organization_addons;
-- safety-ok: see above.
DROP TABLE IF EXISTS sent_usage_reports;
-- safety-ok: see above.
DROP TABLE IF EXISTS processed_webhook_messages;
-- safety-ok: see above.
DROP TABLE IF EXISTS referrals;
-- safety-ok: see above. Dropping the table also drops its cache_version_bump trigger.
DROP TABLE IF EXISTS organization_subscriptions;

DELETE FROM cache_namespace_versions WHERE namespace = 'billing_org_limits';

-- safety-ok: plans no longer exist; nothing reads project_quotas.plan_tier.
ALTER TABLE project_quotas DROP CONSTRAINT IF EXISTS project_quotas_plan_tier_check;
-- safety-ok: see above.
ALTER TABLE project_quotas DROP COLUMN IF EXISTS plan_tier;
