package webhook

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/publicid/publicidtest"
)

// REST-029: no header and no field of a webhook of any kind holds a bare UUID, and a result the customer wrote is
// sent as they wrote it.
func TestDelivery_REST029_NoRequestCarriesABareUUID(t *testing.T) {
	t.Parallel()
	id := domain.NewIDString
	deliveries := map[string]domain.WebhookDelivery{
		"a subscription": {
			RunID: id(), JobID: id(), SubscriptionID: id(), EventID: id(),
			Payload: json.RawMessage(`{"run_id":"` + id() + `","job_id":"` + id() + `","project_id":"` + id() + `","target":{"id":"` + id() + `","kind":"job"}}`),
		},
		"the webhook of a job": {
			RunID: id(), JobID: id(),
			Payload: json.RawMessage(`{"run_id":"` + id() + `","job_id":"` + id() + `","project_id":"` + id() + `","status":"completed"}`),
		},
		"an event wait": {
			EventTriggerID: id(), EventID: id(),
			Payload: json.RawMessage(`{"event_key":"order","trigger_id":"` + id() + `","project_id":"` + id() + `"}`),
		},
		"an old row that kept its payload in the error": {RunID: id(), JobID: id(), LastError: `{"run_id":"` + id() + `"}`},
		"a row with no payload":                         {EventTriggerID: id()},
	}
	type request struct {
		header http.Header
		body   []byte
	}
	receive := func(t *testing.T) (string, <-chan request) {
		t.Helper()
		requests := make(chan request, 1)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
			requests <- request{header: r.Header.Clone(), body: body}
		}))
		t.Cleanup(server.Close)
		return server.URL, requests
	}
	check := func(t *testing.T, requests <-chan request) {
		t.Helper()
		require.Len(t, requests, 1)
		sent := <-requests
		assert.Empty(t, publicidtest.BareHeaders(sent.header), "headers %v", sent.header)
		assert.Empty(t, publicidtest.Bare(sent.body), "body %s", sent.body)
	}
	for name, delivery := range deliveries {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			url, requests := receive(t)
			// The batch case beside this one reads delivery at the same time.
			single := delivery
			single.ID, single.ProjectID, single.WebhookURL, single.MaxAttempts = id(), id(), url, 3
			NewDeliveryWorker(&mockDeliveryStore{subSecret: "a-secret", subURL: url}, slog.Default()).attemptDelivery(context.Background(), &single)
			check(t, requests)
		})
		t.Run(name+" in a batch", func(t *testing.T) {
			t.Parallel()
			url, requests := receive(t)
			batched := delivery
			batched.ID, batched.ProjectID, batched.SubscriptionID, batched.WebhookURL, batched.MaxAttempts = id(), id(), "", url, 3
			NewDeliveryWorker(&mockDeliveryStore{subSecret: "a-secret"}, slog.Default()).
				attemptBatchDelivery(context.Background(), url, []domain.WebhookDelivery{batched, batched})
			check(t, requests)
		})
	}

	t.Run("a result of the customer stays as it is", func(t *testing.T) {
		t.Parallel()
		url, requests := receive(t)
		result := `{"run_id": "` + id() + `",  "n": 1.0}`
		delivery := domain.WebhookDelivery{ID: id(), WebhookURL: url, MaxAttempts: 3, Payload: json.RawMessage(`{"result":` + result + `}`)}
		NewDeliveryWorker(&mockDeliveryStore{subSecret: "a-secret"}, slog.Default()).attemptDelivery(context.Background(), &delivery)
		require.Len(t, requests, 1)
		assert.Equal(t, `{"result":`+result+`}`, string((<-requests).body))
	})
}
