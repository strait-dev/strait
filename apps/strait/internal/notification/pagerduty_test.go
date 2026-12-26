package notification

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/leonardomso/tick/guard"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/testutil"
)

const testRoutingKey = "R0UT1NGKEYCANARY0123456789ABCDEF"

func pagerDutyChannel() *domain.NotificationChannel {
	return &domain.NotificationChannel{
		ID: "ch-1", ProjectID: "proj-1", ChannelType: domain.ChannelTypePagerDuty, Enabled: true,
		Config: json.RawMessage(`{"routing_key":"` + testRoutingKey + `"}`),
	}
}

// fakePagerDuty answers every event with status and records it.
func fakePagerDuty(t *testing.T, status int) (sender *PagerDutySender, events *[]map[string]any) {
	t.Helper()
	events = &[]map[string]any{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))
		var event map[string]any
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&event))
		*events = append(*events, event)
		w.WriteHeader(status)
	}))
	t.Cleanup(srv.Close)
	sender = NewPagerDutySender(srv.Client(), httputil.Strict(), guard.RetryPolicy{})
	sender.endpoint = srv.URL
	return sender, events
}

func TestPagerDutySender_EVT167(t *testing.T) {
	t.Parallel()

	t.Run("EVT-167 an alert has the routing key, the dedupe key and the event", func(t *testing.T) {
		t.Parallel()
		sender, events := fakePagerDuty(t, http.StatusAccepted)
		delivery := newTestDelivery("run.failed", json.RawMessage(`{"run_id":"run-1","status":"failed"}`))

		require.NoError(t, sender.Send(t.Context(), pagerDutyChannel(), delivery))
		require.NoError(t, sender.Send(t.Context(), pagerDutyChannel(), delivery))

		require.Len(t, *events, 2)
		testutil.AssertEqual(t, map[string]any{
			"routing_key":  testRoutingKey,
			"event_action": "trigger",
			"dedup_key":    "del-1",
			"client":       "Strait",
			"payload": map[string]any{
				"summary":        "Strait run.failed: run-1",
				"source":         "strait",
				"severity":       "error",
				"class":          "run.failed",
				"custom_details": map[string]any{"event": `{"run_id":"run-1","status":"failed"}`},
			},
		}, (*events)[0])
		assert.Equal(t, (*events)[0], (*events)[1], "a repeat of one delivery is the same alert")
	})

	t.Run("EVT-167 the worker sends to the Events API and marks the delivery delivered", func(t *testing.T) {
		t.Parallel()
		var address string
		client := &http.Client{Transport: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			address = r.URL.String()
			return &http.Response{StatusCode: http.StatusAccepted, Body: http.NoBody, Header: http.Header{}}, nil
		})}
		w := NewWorker(&channelStore{channel: *pagerDutyChannel()}, client, httputil.Strict())
		delivery := newTestDelivery("run.failed", nil)
		delivery.MaxAttempts = 3

		require.NoError(t, w.dispatch(t.Context(), delivery))

		assert.Equal(t, "https://events.pagerduty.com/v2/enqueue", address)
		assert.Equal(t, "delivered", delivery.Status)
		assert.Empty(t, delivery.LastError)
		assert.NotNil(t, delivery.DeliveredAt)
	})

	for _, tc := range []struct{ event, payload, severity string }{
		{domain.NotificationEventCostAnomaly, `{"severity":"critical"}`, "critical"},
		{domain.NotificationEventCostAnomaly, `{"severity":"high"}`, "error"},
		{domain.NotificationEventCostAnomaly, `{"severity":"low"}`, "warning"},
		{domain.NotificationEventBudgetThreshold, `{}`, "warning"},
		{domain.NotificationEventApprovalExpired, `{}`, "warning"},
		{domain.NotificationEventApprovalRequested, `{}`, "info"},
		{domain.WebhookEventApprovalEscalated, `{}`, "info"},
		{"run.completed", `{}`, "info"},
		{"run.canceled", `{}`, "info"},
		{"run.timed_out", `{}`, "error"},
		{"run.failed", `not json`, "error"},
	} {
		t.Run("EVT-167 severity of "+tc.event+" "+tc.payload, func(t *testing.T) {
			t.Parallel()
			data, _ := payloadMap(json.RawMessage(tc.payload))
			assert.Equal(t, tc.severity, pagerDutySeverity(tc.event, data))
		})
	}

	t.Run("EVT-167 the summary stays under the limit of PagerDuty", func(t *testing.T) {
		t.Parallel()
		assert.LessOrEqual(t, len(pagerDutySummary("run.failed", map[string]any{"run_id": strings.Repeat("x", 5000)})), 1024)
	})

	t.Run("EVT-167 a bad config sends nothing and its error does not repeat the key", func(t *testing.T) {
		t.Parallel()
		for name, config := range map[string]string{
			"missing": `{}`, "empty": `{"routing_key":""}`, "not a string": `{"routing_key":12345}`, "not JSON": testRoutingKey,
			"too long": `{"routing_key":"` + testRoutingKey + `0"}`, "a line break": `{"routing_key":"` + testRoutingKey + `\n"}`,
		} {
			sender, events := fakePagerDuty(t, http.StatusAccepted)
			channel := pagerDutyChannel()
			channel.Config = json.RawMessage(config)
			err := sender.Send(t.Context(), channel, newTestDelivery("run.failed", nil))
			require.ErrorContains(t, err, "routing_key", name)
			assert.NotContains(t, err.Error(), testRoutingKey, name)
			assert.Empty(t, *events, name)
		}
	})

	t.Run("EVT-167 a redirect does not carry the routing key to another host", func(t *testing.T) {
		t.Parallel()
		var leaked atomic.Int32
		other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { leaked.Add(1) }))
		t.Cleanup(other.Close)
		front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, other.URL, http.StatusTemporaryRedirect)
		}))
		t.Cleanup(front.Close)
		// A client that follows redirects, as the zero value does.
		sender := NewPagerDutySender(&http.Client{}, httputil.Strict(), guard.RetryPolicy{})
		sender.endpoint = front.URL

		require.EqualError(t, sender.Send(t.Context(), pagerDutyChannel(), newTestDelivery("run.failed", nil)), "pagerduty returned status 307")
		assert.Zero(t, leaked.Load())
	})
}

// EVT-168: within one attempt PagerDuty is asked again as a webhook is, and a failed attempt climbs the
// ladder every channel has (TestEVT242 holds its later steps).
func TestPagerDutyFaults_EVT168(t *testing.T) {
	t.Parallel()
	all := []time.Duration{time.Second, 2 * time.Second}
	none := []time.Duration{}

	for _, tc := range []struct {
		name      string
		answers   []answer
		waits     []time.Duration
		lastError string
	}{
		{"a 400 is final for the attempt", []answer{{status: 400}}, none, "pagerduty returned status 400"},
		{"a 500 is sent three times", []answer{{status: 500}}, all, "pagerduty returned status 500"},
		{"a 429 too", []answer{{status: 429}}, all, "pagerduty returned status 429"},
		{"a 429 that asks for a longer wait", []answer{{status: 429, retryAfter: "3"}}, []time.Duration{3 * time.Second, 3 * time.Second}, "pagerduty returned status 429"},
		{"a timeout too", []answer{{err: context.DeadlineExceeded}}, all, "send pagerduty notification: Post: context deadline exceeded"},
		{"a transport error too", []answer{{err: errors.New("connection refused")}}, all, "send pagerduty notification: Post: connection refused"},
		{"it stops at the first success", []answer{{status: 503}, {status: 202}}, all[:1], ""},
	} {
		t.Run("EVT-168 "+tc.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				receiver := &scriptedReceiver{answers: tc.answers}
				w := NewWorker(&channelStore{channel: *pagerDutyChannel()}, &http.Client{Transport: receiver}, httputil.Strict())
				delivery := newTestDelivery("run.failed", json.RawMessage(`{}`))
				delivery.MaxAttempts = 2

				require.NoError(t, w.dispatch(t.Context(), delivery))
				assert.Equal(t, tc.waits, receiver.waits())
				assert.Equal(t, tc.lastError, delivery.LastError)
				if tc.lastError == "" {
					assert.Equal(t, "delivered", delivery.Status)
					return
				}
				assert.Equal(t, "pending", delivery.Status)
				require.NotNil(t, delivery.NextRetryAt)
				assert.Equal(t, 30*time.Second, time.Until(*delivery.NextRetryAt))

				require.NoError(t, w.dispatch(t.Context(), delivery))
				assert.Equal(t, statusFailed, delivery.Status, "the last attempt ends the retries")
				assert.Nil(t, delivery.NextRetryAt)
			})
		})
	}

	t.Run("EVT-168 an answer that repeats the key does not reach last_error", func(t *testing.T) {
		t.Parallel()
		client := &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusBadRequest, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("bad key " + testRoutingKey))}, nil
		})}
		w := NewWorker(&channelStore{channel: *pagerDutyChannel()}, client, httputil.Strict())
		delivery := newTestDelivery("run.failed", nil)
		require.NoError(t, w.dispatch(t.Context(), delivery))
		assert.Equal(t, "pagerduty returned status 400", delivery.LastError)
	})
}
