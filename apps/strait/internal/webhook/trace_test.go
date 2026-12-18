package webhook

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/telemetrytest"
)

const (
	firstRunTrace  = "4bf92f3577b34da6a3ce929d0e0e4736"
	secondRunTrace = "0af7651916cd43dd8448eb211c80319c"
)

// traceReceiver is a webhook receiver that keeps the traceparent of each request.
type traceReceiver struct {
	mu      sync.Mutex
	parents []string
}

func (r *traceReceiver) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.parents = append(r.parents, req.Header.Get("Traceparent"))
	w.WriteHeader(http.StatusOK)
}

func deliverTraced(t *testing.T, traces []string, opts ...DeliveryWorkerOption) []string {
	t.Helper()
	receiver := &traceReceiver{}
	server := httptest.NewServer(receiver)
	t.Cleanup(server.Close)
	deliveries := &mockDeliveryStore{}
	due := time.Now().Add(-time.Second)
	for i, trace := range traces {
		parent := ""
		if trace != "" {
			parent = "00-" + trace + "-00f067aa0ba902b7-01"
		}
		require.NoError(t, deliveries.CreateWebhookDelivery(t.Context(), &domain.WebhookDelivery{
			ID: string(rune('a' + i)), WebhookURL: server.URL, Status: domain.WebhookStatusPending, MaxAttempts: 5,
			NextRetryAt: &due, LastError: `{"n":1}`, Traceparent: parent,
		}))
	}
	NewDeliveryWorker(deliveries, slog.New(slog.DiscardHandler), opts...).processBatch(context.Background())
	return receiver.parents
}

// OBS-012: a webhook carries the span of its attempt, in the trace of the run it announces.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS012_AWebhookIsInTheTraceOfItsRun(t *testing.T) {
	rec := telemetrytest.Install(t)
	parents := deliverTraced(t, []string{firstRunTrace})
	require.Len(t, parents, 1)
	assert.Equal(t, firstRunTrace, domain.TraceID(parents[0]))
	span := rec.Span("webhook.AttemptDelivery").SpanContext()
	assert.Equal(t, span.SpanID().String(), parents[0][36:52], "the receiver's parent is the attempt")
}

// OBS-012: one request for the events of two runs is in neither trace and links to both.
//
//nolint:paralleltest // the recorder replaces the globals
func TestOBS012_AWebhookBatchLinksToTheTraceOfEachDelivery(t *testing.T) {
	rec := telemetrytest.Install(t)
	parents := deliverTraced(t, []string{firstRunTrace, secondRunTrace, ""}, WithBatchByURL(true))
	require.Len(t, parents, 1)
	span := rec.Span("webhook.AttemptBatchDelivery")
	assert.Equal(t, span.SpanContext().TraceID().String(), domain.TraceID(parents[0]))
	assert.NotContains(t, []string{firstRunTrace, secondRunTrace}, domain.TraceID(parents[0]))
	linked := make([]string, 0, len(span.Links()))
	for _, link := range span.Links() {
		linked = append(linked, link.SpanContext.TraceID().String())
	}
	assert.ElementsMatch(t, []string{firstRunTrace, secondRunTrace}, linked, "a delivery with no trace has no link")
}
