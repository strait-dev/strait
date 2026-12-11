package webhook

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func TestDeliveryEventID(t *testing.T) {
	t.Parallel()
	eventID := uuid.Must(uuid.NewV7())
	public, err := domain.EncodeID(domain.IDPrefixOutboxEvent, eventID)
	require.NoError(t, err)

	type request struct {
		header []string
		body   []byte
	}
	receiver := func(t *testing.T) (string, <-chan request) {
		t.Helper()
		requests := make(chan request, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, readErr := io.ReadAll(r.Body)
			if readErr != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			requests <- request{header: r.Header.Values("X-Strait-Event-ID"), body: body}
		}))
		t.Cleanup(server.Close)
		return server.URL, requests
	}
	delivery := func(url, id, event string) domain.WebhookDelivery {
		return domain.WebhookDelivery{
			ID: id, EventID: event, RunID: "run-1", WebhookURL: url,
			Status: domain.WebhookStatusPending, MaxAttempts: 5, Payload: json.RawMessage(`{}`),
		}
	}
	send := func(t *testing.T, event string) request {
		t.Helper()
		url, requests := receiver(t)
		d := delivery(url, "delivery-1", event)
		NewDeliveryWorker(&mockDeliveryStore{}, slog.Default()).attemptDelivery(context.Background(), &d)
		require.Len(t, requests, 1)
		return <-requests
	}

	t.Run("EVT-121 a delivery of an event carries its public id in a header", func(t *testing.T) {
		t.Parallel()
		assert.Equal(t, []string{public}, send(t, eventID.String()).header)
	})

	t.Run("EVT-121 a delivery no event produced has no event header", func(t *testing.T) {
		t.Parallel()
		assert.Empty(t, send(t, "").header)
	})

	t.Run("EVT-121 each item of a batch carries the id of its event", func(t *testing.T) {
		t.Parallel()
		url, requests := receiver(t)
		deliveries := []domain.WebhookDelivery{delivery(url, "named", eventID.String()), delivery(url, "unnamed", "")}

		NewDeliveryWorker(&mockDeliveryStore{}, slog.Default()).attemptBatchDelivery(context.Background(), url, deliveries)

		require.Len(t, requests, 1)
		var items []map[string]any
		require.NoError(t, json.Unmarshal((<-requests).body, &items))
		require.Len(t, items, 2)
		assert.Equal(t, public, items[0]["event_id"])
		assert.NotContains(t, items[1], "event_id")
	})
}
