package webhook

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// requestRecorder keeps the dedupe key and body of every request it gets.
type requestRecorder struct {
	url    string
	mu     sync.Mutex
	keys   []string
	bodies [][]byte
}

func newRequestRecorder(t *testing.T) *requestRecorder {
	t.Helper()
	r := &requestRecorder{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		r.mu.Lock()
		r.keys = append(r.keys, req.Header.Get("X-Strait-Dedupe-Key"))
		r.bodies = append(r.bodies, body)
		r.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(server.Close)
	r.url = server.URL
	return r
}

// send makes one attempt of the delivery and returns the key it carried.
func (r *requestRecorder) send(t *testing.T, delivery domain.WebhookDelivery) string {
	t.Helper()
	worker := NewDeliveryWorker(&mockDeliveryStore{subSecret: "whsec_dedupe", subURL: r.url}, slog.Default())
	delivery.WebhookURL = r.url
	delivery.Status = domain.WebhookStatusPending
	delivery.MaxAttempts = 5
	r.mu.Lock()
	before := len(r.keys)
	r.mu.Unlock()

	worker.attemptDelivery(context.Background(), &delivery)

	r.mu.Lock()
	defer r.mu.Unlock()
	require.Len(t, r.keys, before+1)
	require.NotEmpty(t, r.keys[before])
	return r.keys[before]
}

func TestDeliveryDedupeKey(t *testing.T) {
	t.Parallel()

	pipeline := func(id, subscription, run, to, timestamp string) domain.WebhookDelivery {
		return domain.WebhookDelivery{
			ID: id, SubscriptionID: subscription,
			Payload: json.RawMessage(`{"type":"pipeline_status_change","pipeline_run_id":"` + run +
				`","to":"` + to + `","from":"running","timestamp":"` + timestamp + `"}`),
		}
	}

	t.Run("EVT-119 two deliveries of one pipeline change to one subscription share the key", func(t *testing.T) {
		t.Parallel()
		recorder := newRequestRecorder(t)

		// The instance of the release before wrote its own row, at its own time.
		hooked := recorder.send(t, pipeline("delivery-hook", "sub-1", "wfr-1", "completed", "2026-06-07T12:00:00Z"))
		relayed := recorder.send(t, pipeline("delivery-relay", "sub-1", "wfr-1", "completed", "2026-06-07T11:59:59Z"))

		assert.Equal(t, hooked, relayed)
	})

	t.Run("EVT-119 another state, run or subscription has another key", func(t *testing.T) {
		t.Parallel()
		recorder := newRequestRecorder(t)
		keys := []string{
			recorder.send(t, pipeline("d-1", "sub-1", "wfr-1", "failed", "2026-06-07T12:00:00Z")),
			recorder.send(t, pipeline("d-2", "sub-1", "wfr-1", "canceled", "2026-06-07T12:00:00Z")),
			recorder.send(t, pipeline("d-3", "sub-1", "wfr-2", "failed", "2026-06-07T12:00:00Z")),
			recorder.send(t, pipeline("d-4", "sub-2", "wfr-1", "failed", "2026-06-07T12:00:00Z")),
		}
		seen := map[string]bool{}
		for _, key := range keys {
			assert.False(t, seen[key], "key %s repeats", key)
			seen[key] = true
		}
	})

	t.Run("EVT-119 two deliveries of one event wait share the key", func(t *testing.T) {
		t.Parallel()
		recorder := newRequestRecorder(t)
		wait := func(id, trigger string) domain.WebhookDelivery {
			return domain.WebhookDelivery{ID: id, EventTriggerID: trigger, Payload: json.RawMessage(`{"trigger_id":"` + trigger + `"}`)}
		}

		first := recorder.send(t, wait("delivery-hook", "evt:1"))
		assert.Equal(t, first, recorder.send(t, wait("delivery-relay", "evt:1")))
		assert.NotEqual(t, first, recorder.send(t, wait("delivery-other", "evt:2")))
	})

	t.Run("EVT-119 any other delivery keeps its key across retries and shares it with no other", func(t *testing.T) {
		t.Parallel()
		recorder := newRequestRecorder(t)
		run := domain.WebhookDelivery{
			ID: "delivery-run", SubscriptionID: "sub-1", RunID: "run-1",
			Payload: json.RawMessage(`{"type":"run.paused","run_id":"run-1"}`),
		}
		first := recorder.send(t, run)
		retry := run
		retry.Attempts = 3
		assert.Equal(t, first, recorder.send(t, retry))
		again := run
		again.ID = "delivery-run-paused-again"
		assert.NotEqual(t, first, recorder.send(t, again))
	})

	t.Run("EVT-119 a run result that looks like a pipeline change does not set the key", func(t *testing.T) {
		t.Parallel()
		recorder := newRequestRecorder(t)
		run := func(id string) domain.WebhookDelivery {
			return domain.WebhookDelivery{
				ID: id, RunID: "run-1",
				Payload: json.RawMessage(`{"type":"pipeline_status_change","pipeline_run_id":"wfr-1","to":"completed"}`),
			}
		}
		assert.NotEqual(t, recorder.send(t, run("d-1")), recorder.send(t, run("d-2")))
	})

	t.Run("EVT-119 each item of a batch carries the key of its delivery", func(t *testing.T) {
		t.Parallel()
		recorder := newRequestRecorder(t)
		wait := domain.WebhookDelivery{ID: "delivery-wait", EventTriggerID: "evt:batch", Payload: json.RawMessage(`{}`)}
		alone := recorder.send(t, wait)
		job := domain.WebhookDelivery{ID: "delivery-job", RunID: "run-1", Payload: json.RawMessage(`{}`)}
		deliveries := []domain.WebhookDelivery{wait, job}
		for i := range deliveries {
			deliveries[i].WebhookURL = recorder.url
			deliveries[i].MaxAttempts = 5
		}
		worker := NewDeliveryWorker(&mockDeliveryStore{}, slog.Default())

		worker.attemptBatchDelivery(context.Background(), recorder.url, deliveries)

		var items []struct {
			DeliveryID string `json:"delivery_id"`
			DedupeKey  string `json:"dedupe_key"`
		}
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		require.NoError(t, json.Unmarshal(recorder.bodies[len(recorder.bodies)-1], &items))
		require.Len(t, items, 2)
		assert.Equal(t, alone, items[0].DedupeKey)
		assert.NotEmpty(t, items[1].DedupeKey)
		assert.NotEqual(t, items[0].DedupeKey, items[1].DedupeKey)
	})
}
