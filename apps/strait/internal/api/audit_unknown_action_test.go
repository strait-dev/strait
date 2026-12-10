package api

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"

	"strait/internal/domain"
	"strait/internal/telemetry"
)

// An action nobody registered is a bug in the caller. Every emitter drops it,
// writes nothing and counts the drop once, so an alert sees it whichever
// emitter the caller used.
func TestEveryAuditEmitterCountsAnUnknownActionOnce(t *testing.T) {
	t.Parallel()

	const action = "job.delted"
	emitters := map[string]func(*Server, context.Context){
		"synchronous": func(s *Server, ctx context.Context) { s.emitAuditEvent(ctx, action, "job", "job-1", nil) },
		"background":  func(s *Server, ctx context.Context) { s.emitAuditEventAsync(ctx, action, "job", "job-1", nil) },
		"raw": func(s *Server, ctx context.Context) {
			assert.True(t, s.emitAuditEventRawAsync(ctx, action, "job", "job-1", json.RawMessage(`{}`)), "no fallback writes it")
		},
		"required": func(s *Server, ctx context.Context) {
			assert.Error(t, s.createRequiredAuditEvent(ctx, action, "job", "job-1", nil))
		},
	}
	for name, emit := range emitters {
		t.Run("REST-231 the "+name+" emitter", func(t *testing.T) {
			t.Parallel()
			reader := sdkmetric.NewManualReader()
			dropped, err := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)).
				Meter("unknown-action").Int64Counter("strait_audit_events_dropped_total")
			require.NoError(t, err)

			var writes int
			srv := newTestServer(t, &APIStoreMock{
				AppendAuditEventsFunc: perAuditEvent(func(context.Context, *domain.AuditEvent) error {
					writes++
					return nil
				}),
			}, nil, nil)
			srv.metrics = &telemetry.Metrics{AuditEventsDropped: dropped}
			ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
			ctx = context.WithValue(ctx, ctxActorIDKey, "actor-1")
			ctx = context.WithValue(ctx, ctxActorTypeKey, "user")

			emit(srv, ctx)
			srv.Close()

			assert.Zero(t, writes)
			var collected metricdata.ResourceMetrics
			require.NoError(t, reader.Collect(context.Background(), &collected))
			require.Len(t, collected.ScopeMetrics, 1)
			require.Len(t, collected.ScopeMetrics[0].Metrics, 1)
			sum, ok := collected.ScopeMetrics[0].Metrics[0].Data.(metricdata.Sum[int64])
			require.True(t, ok)
			require.Len(t, sum.DataPoints, 1)
			assert.EqualValues(t, 1, sum.DataPoints[0].Value)
			reason, _ := sum.DataPoints[0].Attributes.Value(attribute.Key("reason"))
			assert.Equal(t, "unknown_action", reason.AsString())
		})
	}
}
