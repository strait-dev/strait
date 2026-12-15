package pipelines

import (
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
	"strait/internal/telemetry"
)

// Not parallel: it swaps the package metrics.
//
//nolint:paralleltest // It swaps the package metrics.
func TestPipelineMetricsNameNoTenantOrRun_OBS051(t *testing.T) {
	reader := setupPipelineRuntimeMetrics(t)
	meter := otel.Meter("test")
	wait, err := meter.Float64Histogram("strait_pipeline_step_wait_duration_seconds")
	require.NoError(t, err)
	created, err := meter.Int64Counter("strait_event_triggers_created_total")
	require.NoError(t, err)
	metrics := &telemetry.Metrics{PipelineStepWaitDuration: wait, EventTriggersCreated: created}
	engine := NewPipelineEngine(&mockEngineStore{}, &mockEngineQueue{}, slog.Default()).WithMetrics(metrics)
	callback := NewStepCallback(&mockCallbackStore{}, engine, slog.Default()).WithMetrics(metrics)

	ctx := context.Background()
	run := &domain.PipelineRun{ID: "wfr-1", PipelineID: "wf-1", ProjectID: "proj-1"}
	recordPipelineActiveRunDelta(ctx, 1)
	callback.recordStepWaitDuration(ctx, domain.PipelineStepRun{CreatedAt: time.Now()})
	engine.recordEventTriggerCreated(ctx, &domain.EventTrigger{
		ProjectID: run.ProjectID, PipelineRunID: run.ID,
		SourceType: domain.EventSourcePipelineStep, TriggerType: "event",
	})

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(ctx, &collected))
	labels := map[string][]attribute.Set{}
	for _, scope := range collected.ScopeMetrics {
		for _, m := range scope.Metrics {
			switch data := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, point := range data.DataPoints {
					labels[m.Name] = append(labels[m.Name], point.Attributes)
				}
			case metricdata.Histogram[float64]:
				for _, point := range data.DataPoints {
					labels[m.Name] = append(labels[m.Name], point.Attributes)
				}
			}
		}
	}

	for _, name := range []string{
		"strait_pipeline_active_runs",
		"strait_pipeline_step_wait_duration_seconds",
		"strait_event_triggers_created_total",
	} {
		require.NotEmpty(t, labels[name], name)
		for _, set := range labels[name] {
			for _, label := range set.ToSlice() {
				assert.NotContains(t, []string{"proj-1", "wfr-1"}, label.Value.AsString(),
					"%s names a tenant or a run in %s", name, label.Key)
			}
		}
	}
}
