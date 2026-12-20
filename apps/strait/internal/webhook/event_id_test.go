package webhook

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync/atomic"
	"testing"

	"github.com/google/uuid"
	"github.com/samber/lo"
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
			requests <- request{header: r.Header.Values("X-Strait-Event-Id"), body: body}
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

// Two events of one run go to one endpoint, and the first is refused once, so they arrive the wrong way round.
func TestDeliveryOrderAfterARetry(t *testing.T) {
	t.Parallel()

	t.Run("EVT-058 a consumer orders and dedupes deliveries that a retry put out of order", func(t *testing.T) {
		t.Parallel()
		type arrival struct {
			EventID string `json:"event_id"`
			Seq     int64  `json:"seq"`
			Status  string `json:"status"`
		}
		const secret = "whsec_order"
		var (
			calls    atomic.Int32
			arrivals = make(chan arrival, 4)
		)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			body, err := io.ReadAll(r.Body)
			signed := "v1=" + ComputeTimestampedHMACSHA256(secret, r.Header.Get("X-Strait-Timestamp"), body)
			var got arrival
			if err != nil || r.Header.Get("X-Strait-Signature") != signed || json.Unmarshal(body, &got) != nil ||
				r.Header.Get("X-Strait-Event-Id") != got.EventID {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			arrivals <- got
		}))
		t.Cleanup(server.Close)
		delivery := func(seq int64, status string) *domain.WebhookDelivery {
			event := uuid.Must(uuid.NewV7()).String()
			payload, err := json.Marshal(arrival{EventID: domain.PublicEventID(event), Seq: seq, Status: status})
			require.NoError(t, err)
			return &domain.WebhookDelivery{
				ID: status, EventID: event, SubscriptionID: "sub", WebhookURL: server.URL,
				Status: domain.WebhookStatusPending, MaxAttempts: 5, Payload: payload,
			}
		}
		worker := NewDeliveryWorker(&mockDeliveryStore{subSecret: secret, subURL: server.URL}, slog.Default())
		running, completed := delivery(7, "running"), delivery(8, "completed")

		worker.attemptDelivery(context.Background(), running)
		worker.attemptDelivery(context.Background(), completed)
		worker.attemptDelivery(context.Background(), running)
		worker.attemptDelivery(context.Background(), completed)
		close(arrivals)

		received := lo.ChannelToSlice(arrivals)
		assert.Equal(t, []int64{8, 7, 8}, lo.Map(received, func(a arrival, _ int) int64 { return a.Seq }), "as they arrived")
		once := lo.UniqBy(received, func(a arrival) string { return a.EventID })
		slices.SortFunc(once, func(a, b arrival) int { return cmp.Compare(a.Seq, b.Seq) })
		assert.Equal(t, []string{"running", "completed"}, lo.Map(once, func(a arrival, _ int) string { return a.Status }))
	})
}
