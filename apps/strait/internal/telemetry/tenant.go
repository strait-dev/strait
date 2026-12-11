package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/trace"
)

// Tenant, job, run and pipeline identifiers are unbounded: one value per
// project, environment, job, run, workflow, step or customer host. They belong
// on spans and logs, where each value costs one record, and never on metric
// labels, where each value costs one time series per instrument.
const (
	TenantAttrProjectID     attribute.Key = "strait.project_id"
	TenantAttrEnvironmentID attribute.Key = "strait.environment_id"
)

// metricDeniedAttributeKeys are the attribute keys the meter provider strips
// from every instrument, whatever a call site passes.
var metricDeniedAttributeKeys = []attribute.Key{
	"project",
	"project_id",
	"job_id",
	"environment_id",
	"org_id",
	"run_id",
	"workflow_run_id",
	"workflow_id",
	"step_ref",
	"url_host",
	TenantAttrProjectID,
	TenantAttrEnvironmentID,
}

// tenantLabelDenyView removes those identifiers from every metric stream. It is the cardinality backstop behind the call-site rule.
func tenantLabelDenyView() sdkmetric.View {
	return sdkmetric.NewView(
		sdkmetric.Instrument{Name: "*"},
		sdkmetric.Stream{AttributeFilter: attribute.NewDenyKeysFilter(metricDeniedAttributeKeys...)},
	)
}

// SetSpanTenant records the project and environment on the span in ctx. Empty
// values are skipped. It is a no-op when ctx carries no recording span.
func SetSpanTenant(ctx context.Context, projectID, environmentID string) {
	span := trace.SpanFromContext(ctx)
	if !span.IsRecording() {
		return
	}
	if projectID != "" {
		span.SetAttributes(TenantAttrProjectID.String(projectID))
	}
	if environmentID != "" {
		span.SetAttributes(TenantAttrEnvironmentID.String(environmentID))
	}
}
