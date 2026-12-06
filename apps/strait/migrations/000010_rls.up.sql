-- Row level security: which tables enforce it and the tenant isolation policies.

ALTER TABLE api_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE audit_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE batch_operations ENABLE ROW LEVEL SECURITY;
ALTER TABLE cost_stats_hourly ENABLE ROW LEVEL SECURITY;
ALTER TABLE environments ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_sources ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_subscriptions ENABLE ROW LEVEL SECURITY;
ALTER TABLE event_triggers ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_groups ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_memory ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_runs ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_secrets ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_slo_evaluations ENABLE ROW LEVEL SECURITY;
ALTER TABLE job_slos ENABLE ROW LEVEL SECURITY;
ALTER TABLE jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE log_drains ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_channels ENABLE ROW LEVEL SECURITY;
ALTER TABLE notification_deliveries ENABLE ROW LEVEL SECURITY;
ALTER TABLE resource_policies ENABLE ROW LEVEL SECURITY;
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
ALTER TABLE audit_events FORCE ROW LEVEL SECURITY;
ALTER TABLE batch_operations FORCE ROW LEVEL SECURITY;
ALTER TABLE cost_stats_hourly FORCE ROW LEVEL SECURITY;
ALTER TABLE environments FORCE ROW LEVEL SECURITY;
ALTER TABLE event_sources FORCE ROW LEVEL SECURITY;
ALTER TABLE event_subscriptions FORCE ROW LEVEL SECURITY;
ALTER TABLE event_triggers FORCE ROW LEVEL SECURITY;
ALTER TABLE job_groups FORCE ROW LEVEL SECURITY;
ALTER TABLE job_memory FORCE ROW LEVEL SECURITY;
ALTER TABLE job_runs FORCE ROW LEVEL SECURITY;
ALTER TABLE job_secrets FORCE ROW LEVEL SECURITY;
ALTER TABLE job_slo_evaluations FORCE ROW LEVEL SECURITY;
ALTER TABLE job_slos FORCE ROW LEVEL SECURITY;
ALTER TABLE jobs FORCE ROW LEVEL SECURITY;
ALTER TABLE log_drains FORCE ROW LEVEL SECURITY;
ALTER TABLE notification_channels FORCE ROW LEVEL SECURITY;
ALTER TABLE notification_deliveries FORCE ROW LEVEL SECURITY;
ALTER TABLE resource_policies FORCE ROW LEVEL SECURITY;
ALTER TABLE tag_policies FORCE ROW LEVEL SECURITY;
ALTER TABLE webhook_deliveries FORCE ROW LEVEL SECURITY;
ALTER TABLE webhook_subscriptions FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_policies FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_runs FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_steps FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_version_steps FORCE ROW LEVEL SECURITY;
ALTER TABLE workflow_versions FORCE ROW LEVEL SECURITY;
ALTER TABLE workflows FORCE ROW LEVEL SECURITY;

CREATE POLICY tenant_isolation ON api_keys USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON audit_events USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON batch_operations USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON cost_stats_hourly USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON environments USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON event_sources USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON event_subscriptions USING ((EXISTS ( SELECT 1
   FROM event_sources es
  WHERE ((es.id = event_subscriptions.source_id) AND ((es.project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON event_triggers USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_groups USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_memory USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_runs USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_secrets USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON job_slo_evaluations USING ((EXISTS ( SELECT 1
   FROM job_slos s
  WHERE ((s.id = job_slo_evaluations.slo_id) AND ((s.project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON job_slos USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON jobs USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON log_drains USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON notification_channels USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON notification_deliveries USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON resource_policies USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON tag_policies USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON webhook_deliveries USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON webhook_subscriptions USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflow_policies USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflow_runs USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflow_steps USING ((EXISTS ( SELECT 1
   FROM workflows w
  WHERE ((w.id = workflow_steps.workflow_id) AND ((w.project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)))))) WITH CHECK ((EXISTS ( SELECT 1
   FROM workflows w
  WHERE ((w.id = workflow_steps.workflow_id) AND ((w.project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON workflow_version_steps USING ((EXISTS ( SELECT 1
   FROM workflow_versions wv
  WHERE ((wv.id = workflow_version_steps.workflow_version_id) AND ((wv.project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text))))));

CREATE POLICY tenant_isolation ON workflow_versions USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));

CREATE POLICY tenant_isolation ON workflows USING (((project_id = current_setting('app.current_project_id'::text, true)) OR (current_setting('app.current_project_id'::text, true) = ''::text)));
