CREATE INDEX idx_billing_cost_events_org_period ON billing_cost_events USING btree (org_id, period_date);

CREATE INDEX idx_billing_cost_events_project_period ON billing_cost_events USING btree (project_id, period_date);
