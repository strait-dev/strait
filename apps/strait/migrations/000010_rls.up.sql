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

-- The project that app.current_project_id names, or NULL when the setting is unset, is not a
-- uuid, or is the nil uuid (which marks rows with no project). A NULL here matches no row, so a
-- tenant policy then shows nothing unless the setting is the empty string.
CREATE FUNCTION rls_project_id() RETURNS uuid
    LANGUAGE sql STABLE PARALLEL SAFE
    RETURN CASE
        WHEN pg_input_is_valid(current_setting('app.current_project_id'::text, true), 'uuid'::text)
        THEN NULLIF((current_setting('app.current_project_id'::text, true))::uuid, '00000000-0000-0000-0000-000000000000'::uuid)
    END;

CREATE POLICY tenant_isolation ON api_keys USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON batch_operations USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON cost_stats_hourly USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON environments USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON event_sources USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));
CREATE POLICY tenant_isolation ON events USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON event_subscriptions USING ((EXISTS ( SELECT 1
   FROM event_sources es
  WHERE ((es.id = event_subscriptions.source_id) AND ((es.project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON event_triggers USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_groups USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_memory USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON secrets USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON connections USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_slo_evaluations USING ((EXISTS ( SELECT 1
   FROM job_slos s
  WHERE ((s.id = job_slo_evaluations.slo_id) AND ((s.project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON job_slos USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON jobs USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON log_drains USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON notification_channels USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON notification_deliveries USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON record_checkpoints USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON record_entries USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON record_heads USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON record_legal_holds USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON resource_policies USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON run_attempts USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON run_slots USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON trigger_keys USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON runs USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON tag_policies USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON webhook_deliveries USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON webhook_subscriptions USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflow_policies USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflow_runs USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflow_steps USING ((EXISTS ( SELECT 1
   FROM workflows w
  WHERE ((w.id = workflow_steps.workflow_id) AND ((w.project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)))))) WITH CHECK ((EXISTS ( SELECT 1
   FROM workflows w
  WHERE ((w.id = workflow_steps.workflow_id) AND ((w.project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON workflow_version_steps USING ((EXISTS ( SELECT 1
   FROM workflow_versions wv
  WHERE ((wv.id = workflow_version_steps.workflow_version_id) AND ((wv.project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON workflow_versions USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflows USING (((project_id = rls_project_id()) OR (current_setting('app.current_project_id'::text, true) = ''::text)));
