-- Row level security: which tables enforce it and the tenant isolation policies.

ALTER TABLE api_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE batch_operations ENABLE ROW LEVEL SECURITY;
ALTER TABLE cost_stats_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE environments ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_sources ENABLE ROW LEVEL SECURITY;
ALTER TABLE events ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_subscriptions ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_triggers ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_groups ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_memory ENABLE ROW LEVEL SECURITY;
ALTER TABLE secrets ENABLE ROW LEVEL SECURITY;
ALTER TABLE connections ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_slo_evaluations ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_slos ENABLE ROW LEVEL SECURITY;
ALTER TABLE jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE log_drains ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_channels ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_checkpoints ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_heads ENABLE ROW LEVEL SECURITY;
ALTER TABLE record_legal_holds ENABLE ROW LEVEL SECURITY;
ALTER TABLE resource_policies ENABLE ROW LEVEL SECURITY;
ALTER TABLE run_attempts ENABLE ROW LEVEL SECURITY;
ALTER TABLE run_slots ENABLE ROW LEVEL SECURITY;
ALTER TABLE trigger_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE tag_policies ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE webhook_subscriptions ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_policies ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_steps ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_version_steps ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflows ENABLE ROW LEVEL SECURITY;

ALTER TABLE api_keys FORCE ROW LEVEL SECURITY;
ALTER TABLE batch_operations FORCE ROW LEVEL SECURITY;
ALTER TABLE cost_stats_hourly FORCE ROW LEVEL SECURITY;
ALTER TABLE environments FORCE ROW LEVEL SECURITY;
ALTER TABLE event_sources FORCE ROW LEVEL SECURITY;
ALTER TABLE events FORCE ROW LEVEL SECURITY;
ALTER TABLE event_subscriptions FORCE ROW LEVEL SECURITY;
ALTER TABLE event_triggers FORCE ROW LEVEL SECURITY;
ALTER TABLE job_groups FORCE ROW LEVEL SECURITY;
ALTER TABLE job_memory FORCE ROW LEVEL SECURITY;
ALTER TABLE secrets FORCE ROW LEVEL SECURITY;
ALTER TABLE connections FORCE ROW LEVEL SECURITY;
ALTER TABLE job_slo_evaluations FORCE ROW LEVEL SECURITY;
ALTER TABLE job_slos FORCE ROW LEVEL SECURITY;
ALTER TABLE jobs FORCE ROW LEVEL SECURITY;
ALTER TABLE log_drains FORCE ROW LEVEL SECURITY;
ALTER TABLE notification_channels FORCE ROW LEVEL SECURITY;
ALTER TABLE notification_deliveries FORCE ROW LEVEL SECURITY;
ALTER TABLE record_checkpoints FORCE ROW LEVEL SECURITY;
ALTER TABLE record_entries FORCE ROW LEVEL SECURITY;
ALTER TABLE record_heads FORCE ROW LEVEL SECURITY;
ALTER TABLE record_legal_holds FORCE ROW LEVEL SECURITY;
ALTER TABLE resource_policies FORCE ROW LEVEL SECURITY;
ALTER TABLE run_attempts FORCE ROW LEVEL SECURITY;
ALTER TABLE run_slots FORCE ROW LEVEL SECURITY;
ALTER TABLE trigger_keys FORCE ROW LEVEL SECURITY;
ALTER TABLE runs FORCE ROW LEVEL SECURITY;
ALTER TABLE tag_policies FORCE ROW LEVEL SECURITY;
ALTER TABLE webhook_deliveries FORCE ROW LEVEL SECURITY;
ALTER TABLE webhook_subscriptions FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_policies FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_runs FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_steps FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_version_steps FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_versions FORCE ROW LEVEL SECURITY;
ALTER TABLE workflows FORCE ROW LEVEL SECURITY;

-- The project that app.current_project_id names, or NULL when the setting is unset, is empty,
-- is not a uuid, or is the nil uuid (which marks rows with no project). A NULL here matches no
-- row.
CREATE FUNCTION rls_project_id() RETURNS uuid
    LANGUAGE sql STABLE PARALLEL SAFE
    RETURN CASE
        WHEN pg_input_is_valid(current_setting('app.current_project_id'::text, true), 'uuid'::text)
        THEN NULLIF((current_setting('app.current_project_id'::text, true))::uuid, '00000000-0000-0000-0000-000000000000'::uuid)
    END;

-- Whether the session may reach every project's rows: it asked for the platform scope and names
-- no project. A transaction that names a project is held to it on a platform connection too.
-- Neither an unset project nor the empty string a scoped transaction leaves behind is a scope.
-- The server asks for it on its platform pool only (store.PlatformContext).
CREATE FUNCTION rls_platform() RETURNS boolean
    LANGUAGE sql STABLE PARALLEL SAFE
    RETURN COALESCE(current_setting('app.platform_scope'::text, true), ''::text) = 'on'::text
        AND COALESCE(current_setting('app.current_project_id'::text, true), ''::text) = ''::text;

CREATE POLICY tenant_isolation ON api_keys USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON batch_operations USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON cost_stats_hourly USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON environments USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON event_sources USING (((project_id = rls_project_id()) OR rls_platform()));
CREATE POLICY tenant_isolation ON events USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON event_subscriptions USING ((EXISTS ( SELECT 1
   FROM event_sources es
  WHERE ((es.id = event_subscriptions.source_id) AND ((es.project_id = rls_project_id()) OR rls_platform())))));

CREATE POLICY tenant_isolation ON event_triggers USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON job_groups USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON job_memory USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON secrets USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON connections USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON job_slo_evaluations USING ((EXISTS ( SELECT 1
   FROM job_slos s
  WHERE ((s.id = job_slo_evaluations.slo_id) AND ((s.project_id = rls_project_id()) OR rls_platform())))));

CREATE POLICY tenant_isolation ON job_slos USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON jobs USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON log_drains USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON notification_channels USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON notification_deliveries USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON record_checkpoints USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON record_entries USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON record_heads USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON record_legal_holds USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON resource_policies USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON run_attempts USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON run_slots USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON trigger_keys USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON runs USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON tag_policies USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON webhook_deliveries USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON webhook_subscriptions USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON workflow_policies USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON workflow_runs USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON workflow_steps USING ((EXISTS ( SELECT 1
   FROM workflows w
  WHERE ((w.id = workflow_steps.workflow_id) AND ((w.project_id = rls_project_id()) OR rls_platform()))))) WITH CHECK ((EXISTS ( SELECT 1
   FROM workflows w
  WHERE ((w.id = workflow_steps.workflow_id) AND ((w.project_id = rls_project_id()) OR rls_platform())))));

CREATE POLICY tenant_isolation ON workflow_version_steps USING ((EXISTS ( SELECT 1
   FROM workflow_versions wv
  WHERE ((wv.id = workflow_version_steps.workflow_version_id) AND ((wv.project_id = rls_project_id()) OR rls_platform())))));

CREATE POLICY tenant_isolation ON workflow_versions USING (((project_id = rls_project_id()) OR rls_platform()));

CREATE POLICY tenant_isolation ON workflows USING (((project_id = rls_project_id()) OR rls_platform()));

-- Tables that hold a project's rows but were not guarded before.
ALTER TABLE billing_cost_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE billing_cost_events FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON billing_cost_events USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE cost_budgets ENABLE ROW LEVEL SECURITY;
ALTER TABLE cost_budgets FORCE ROW LEVEL SECURITY;
-- An organization's own budgets have no project. A project reads the ones of its organization,
-- which apply to its runs, and writes only its own.
CREATE POLICY tenant_isolation ON cost_budgets
    USING (((project_id = rls_project_id()) OR rls_platform()
        OR (project_id IS NULL AND org_id = (SELECT p.org_id FROM projects p WHERE p.id = rls_project_id()))))
    WITH CHECK (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE cost_holds ENABLE ROW LEVEL SECURITY;
ALTER TABLE cost_holds FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON cost_holds USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE cost_reservations ENABLE ROW LEVEL SECURITY;
ALTER TABLE cost_reservations FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON cost_reservations USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE usage_daily ENABLE ROW LEVEL SECURITY;
ALTER TABLE usage_daily FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON usage_daily USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE oidc_claim_mappings ENABLE ROW LEVEL SECURITY;
ALTER TABLE oidc_claim_mappings FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON oidc_claim_mappings USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE project_member_roles ENABLE ROW LEVEL SECURITY;
ALTER TABLE project_member_roles FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON project_member_roles USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE project_roles ENABLE ROW LEVEL SECURITY;
ALTER TABLE project_roles FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON project_roles USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE project_rate_limits ENABLE ROW LEVEL SECURITY;
ALTER TABLE project_rate_limits FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON project_rate_limits USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE project_settings ENABLE ROW LEVEL SECURITY;
ALTER TABLE project_settings FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON project_settings USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE idempotency_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE idempotency_keys FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON idempotency_keys USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE canary_deployments ENABLE ROW LEVEL SECURITY;
ALTER TABLE canary_deployments FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON canary_deployments USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE deployment_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE deployment_versions FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON deployment_versions USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE job_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_versions FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON job_versions USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE workflow_simulations ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_simulations FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_simulations USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE workflow_snapshots ENABLE ROW LEVEL SECURITY;
ALTER TABLE workflow_snapshots FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workflow_snapshots USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE batch_buffer ENABLE ROW LEVEL SECURITY;
ALTER TABLE batch_buffer FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON batch_buffer USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE debounce_pending ENABLE ROW LEVEL SECURITY;
ALTER TABLE debounce_pending FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON debounce_pending USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE enqueue_outbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE enqueue_outbox FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON enqueue_outbox USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE enqueue_outbox_history ENABLE ROW LEVEL SECURITY;
ALTER TABLE enqueue_outbox_history FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON enqueue_outbox_history USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE worker_tasks ENABLE ROW LEVEL SECURITY;
ALTER TABLE worker_tasks FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON worker_tasks USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE workers ENABLE ROW LEVEL SECURITY;
ALTER TABLE workers FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON workers USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE job_stats_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_stats_hourly FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON job_stats_hourly USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE audit_events_deadletter ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_events_deadletter FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON audit_events_deadletter USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE audit_signing_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_signing_keys FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON audit_signing_keys USING (((project_id = rls_project_id()) OR rls_platform()));
ALTER TABLE project_tombstones ENABLE ROW LEVEL SECURITY;
ALTER TABLE project_tombstones FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON project_tombstones USING (((project_id = rls_project_id()) OR rls_platform()));
