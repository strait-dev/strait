package scheduler

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
	"strait/internal/testutil/telemetrytest"
)

// OBS-010: a run the scheduler starts has a trace of its own, linked to the pass that started it.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS010_ARunOfTheSchedulerStartsATraceLinkedToThePass(t *testing.T) {
	rec := telemetrytest.Install(t)
	ctx, pass := otel.Tracer("strait").Start(t.Context(), "pass")
	buffered := map[string]string{"batch_key": "k"}
	first, second := withNewRunTrace(ctx, "cron.FireJob", buffered), withNewRunTrace(ctx, "cron.FireJob", nil)
	pass.End()

	assert.Equal(t, map[string]string{"batch_key": "k"}, buffered, "the metadata given is not changed")
	assert.Equal(t, "k", first["batch_key"])
	assert.NotEqual(t, domain.RunTraceID(first), domain.RunTraceID(second))
	for i, span := range rec.SpansNamed("cron.FireJob") {
		assert.False(t, span.Parent().IsValid())
		assert.Equal(t, span.SpanContext().TraceID().String(), domain.RunTraceID([]map[string]string{first, second}[i]))
		if assert.Len(t, span.Links(), 1) {
			assert.Equal(t, pass.SpanContext(), span.Links()[0].SpanContext)
		}
	}
}
