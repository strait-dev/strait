package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

type eventDispatchResponse struct {
	Dispatched int                          `json:"dispatched"`
	EventID    string                       `json:"event_id"`
	Duplicate  bool                         `json:"duplicate"`
	Results    []domain.InboundEventOutcome `json:"results"`
}

func (r eventDispatchResponse) of(t *testing.T, subscriptionID string) domain.InboundEventOutcome {
	t.Helper()
	for _, outcome := range r.Results {
		if outcome.SubscriptionID == subscriptionID {
			return outcome
		}
	}
	require.Failf(t, "no outcome", "subscription %q is not in %+v", subscriptionID, r.Results)
	return domain.InboundEventOutcome{}
}

func eventDispatchSend(t *testing.T, srv *Server, extra string, headers map[string]string) (int, eventDispatchResponse) {
	t.Helper()
	req := authedRequest(http.MethodPost, "/v1/events/dispatch",
		`{"source":"my-source","project_id":"proj-1","payload":{"type":"deploy"}`+extra+`}`)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	var resp eventDispatchResponse
	if w.Code == http.StatusOK || w.Code == http.StatusServiceUnavailable {
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	}
	return w.Code, resp
}

func TestEventDispatch_OneTriggerCallPerSubscription(t *testing.T) {
	t.Parallel()
	es := newTrigEventStore("job-1", "job-2")
	es.setSubs(trigJobSub("sub-1", "job-1", true, ""), trigJobSub("sub-2", "job-2", true, ""))
	rec := &trigRunRecorder{}
	srv := newTestServer(t, es.mock(), rec.queue(), nil)

	status, resp := eventDispatchSend(t, srv, "", nil)
	require.Equal(t, http.StatusOK, status)
	require.Len(t, rec.runs, 2)

	t.Run("TRIG-047 each run carries the key derived from the event and its subscription", func(t *testing.T) {
		t.Parallel()

		assert.NotEmpty(t, resp.EventID)
		assert.Equal(t, "event:"+resp.EventID+":sub-1", rec.runs[0].IdempotencyKey)
		assert.Equal(t, "event:"+resp.EventID+":sub-2", rec.runs[1].IdempotencyKey)
		assert.Equal(t, rec.runs[0].ID, resp.of(t, "sub-1").RunID)
	})

	t.Run("TRIG-082 the run acts through the subscription", func(t *testing.T) {
		t.Parallel()

		assert.Equal(t, "event_subscription:sub-1", rec.runs[0].CreatedBy)
		assert.Equal(t, "event", rec.runs[0].TriggeredBy)
	})
}

func TestEventDispatch_SubscriptionRecordsItsCreator(t *testing.T) {
	t.Parallel()
	var created domain.EventSubscription
	ms := &APIStoreMock{
		GetEventSourceFunc: func(_ context.Context, id, projectID string) (*domain.EventSource, error) {
			return &domain.EventSource{ID: id, ProjectID: projectID, Enabled: true}, nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true}, nil
		},
		CreateEventSubscriptionFunc: func(_ context.Context, sub *domain.EventSubscription) error {
			created = *sub
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:subscriber")

	_, err := srv.handleSubscribeToEventSource(ctx, &SubscribeToEventSourceInput{
		SourceID: "src-1",
		Body:     SubscribeToEventSourceRequest{TargetType: "job", TargetID: "job-1"},
	})

	require.NoError(t, err)
	assert.Equal(t, "apikey:subscriber", created.CreatedBy, "TRIG-082 the trigger records its creator for audit")
}

func TestEventDispatch_RejectionsAreRecordedAndTheEventAccepted(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-077 a filter that cannot be evaluated is no match, is recorded and leaves others alone", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1", "job-2")
		es.setSubs(
			trigJobSub("sub-broken", "job-1", true, `{"eq":"not-a-list"}`),
			trigJobSub("sub-ok", "job-2", true, ""),
		)
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		status, resp := eventDispatchSend(t, srv, "", nil)

		require.Equal(t, http.StatusOK, status)
		assert.Equal(t, []string{"job-2"}, rec.jobIDs())
		assert.Equal(t, domain.InboundEventRejected, resp.of(t, "sub-broken").Result)
		assert.Equal(t, "filter_error", resp.of(t, "sub-broken").Reason)
	})

	t.Run("TRIG-081 a trigger over its limit starts no run and records why", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1", "job-2")
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""), trigJobSub("sub-2", "job-2", true, ""))
		rec := &trigRunRecorder{fail: func(run *domain.JobRun) error {
			if run.JobID == "job-1" {
				return errTriggerJobRateLimitExceeded
			}
			return nil
		}}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		status, resp := eventDispatchSend(t, srv, "", nil)

		require.Equal(t, http.StatusOK, status)
		assert.Equal(t, 1, resp.Dispatched)
		assert.Equal(t, domain.InboundEventRejected, resp.of(t, "sub-1").Result)
		assert.Equal(t, "rate_limit", resp.of(t, "sub-1").Reason)
		assert.Empty(t, resp.of(t, "sub-1").RunID)
	})
}

func TestEventDispatch_PartialFailureAndRedelivery(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T) (*Server, *trigRunRecorder) {
		t.Helper()
		es := newTrigEventStore("job-a", "job-b")
		es.setSubs(trigJobSub("sub-a", "job-a", true, ""), trigJobSub("sub-b", "job-b", true, ""))
		var failures atomic.Int32
		rec := &trigRunRecorder{fail: func(run *domain.JobRun) error {
			if run.JobID == "job-b" && failures.Add(1) == 1 {
				return errors.New("queue unavailable")
			}
			return nil
		}}
		return newTestServer(t, es.mock(), rec.queue(), nil), rec
	}

	t.Run("TRIG-085 one failing target is recorded and the redelivery starts only that one", func(t *testing.T) {
		t.Parallel()
		srv, rec := newServer(t)

		status, first := eventDispatchSend(t, srv, `,"dedupe_key":"deploy-1"`, nil)
		require.Equal(t, http.StatusServiceUnavailable, status)
		assert.Equal(t, 1, first.Dispatched)
		assert.Equal(t, domain.InboundEventStarted, first.of(t, "sub-a").Result)
		assert.Equal(t, domain.InboundEventFailed, first.of(t, "sub-b").Result)

		status, second := eventDispatchSend(t, srv, `,"dedupe_key":"deploy-1"`, nil)
		require.Equal(t, http.StatusOK, status)
		assert.True(t, second.Duplicate)
		assert.Equal(t, first.EventID, second.EventID)
		assert.Equal(t, 1, second.Dispatched)
		assert.Equal(t, domain.InboundEventStarted, second.of(t, "sub-b").Result)
		assert.Equal(t, []string{"job-a", "job-b"}, rec.jobIDs())
	})

	t.Run("TRIG-085 an event whose every target failed is stored and answers 503 with the results", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-a")
		es.setSubs(trigJobSub("sub-a", "job-a", true, ""))
		var failures atomic.Int32
		rec := &trigRunRecorder{fail: func(*domain.JobRun) error {
			if failures.Add(1) == 1 {
				return errors.New("queue unavailable")
			}
			return nil
		}}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		status, first := eventDispatchSend(t, srv, `,"dedupe_key":"deploy-2"`, nil)
		require.Equal(t, http.StatusServiceUnavailable, status)
		assert.Zero(t, first.Dispatched)
		assert.Equal(t, domain.InboundEventFailed, first.of(t, "sub-a").Result)

		status, second := eventDispatchSend(t, srv, `,"dedupe_key":"deploy-2"`, nil)
		require.Equal(t, http.StatusOK, status)
		assert.Equal(t, first.EventID, second.EventID)
		assert.Equal(t, 1, second.Dispatched)
		assert.Equal(t, []string{"job-a"}, rec.jobIDs())
	})

	t.Run("TRIG-085 an event without a key or signature answers 200 with the failed target", func(t *testing.T) {
		t.Parallel()
		srv, rec := newServer(t)

		status, resp := eventDispatchSend(t, srv, "", nil)

		require.Equal(t, http.StatusOK, status, "a retry would start job-a again")
		assert.Equal(t, 1, resp.Dispatched)
		assert.Equal(t, domain.InboundEventStarted, resp.of(t, "sub-a").Result)
		assert.Equal(t, domain.InboundEventFailed, resp.of(t, "sub-b").Result)
		assert.Equal(t, []string{"job-a"}, rec.jobIDs())
	})

	t.Run("TRIG-086 a redelivery with the same Idempotency-Key header starts nothing twice", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-a")
		es.setSubs(trigJobSub("sub-a", "job-a", true, ""))
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)
		header := map[string]string{"Idempotency-Key": "delivery-7"}

		_, first := eventDispatchSend(t, srv, "", header)
		status, second := eventDispatchSend(t, srv, "", header)

		require.Equal(t, http.StatusOK, status)
		assert.True(t, second.Duplicate)
		assert.Zero(t, second.Dispatched)
		assert.Equal(t, first.of(t, "sub-a"), second.of(t, "sub-a"))
		assert.Len(t, rec.jobIDs(), 1)
	})

	t.Run("TRIG-067 an over-long dedupe key is refused", func(t *testing.T) {
		t.Parallel()
		srv, rec := newServer(t)
		status, _ := eventDispatchSend(t, srv, "", map[string]string{"Idempotency-Key": string(make([]byte, eventDispatchMaxDedupeKeyLen+1))})
		assert.Equal(t, http.StatusBadRequest, status)
		assert.Empty(t, rec.jobIDs())
	})
}

func TestEventDispatch_WakesAWaitAndStartsARun(t *testing.T) {
	t.Parallel()

	newServer := func(t *testing.T, wakeErr, enqueueErr error) (*Server, *trigRunRecorder, *atomic.Int32) {
		t.Helper()
		es := newTrigEventStore("job-a")
		es.setSubs(trigJobSub("sub-a", "job-a", true, ""))
		ms := es.mock()
		ms.GetEventTriggerByEventKeyForProjectFunc = func(_ context.Context, eventKey, projectID string) (*domain.EventTrigger, error) {
			return &domain.EventTrigger{
				ID: "wait-1", ProjectID: projectID, EventKey: eventKey,
				Status: domain.EventTriggerStatusWaiting, RequestedAt: time.Now(),
			}, nil
		}
		woken := &atomic.Int32{}
		ms.UpdateEventTriggerStatusFromScopedFunc = func(context.Context, store.TenantScope, string, string, string, json.RawMessage, *time.Time, string) error {
			if wakeErr != nil {
				return wakeErr
			}
			woken.Add(1)
			return nil
		}
		rec := &trigRunRecorder{fail: func(*domain.JobRun) error { return enqueueErr }}
		return newTestServer(t, ms, rec.queue(), nil), rec, woken
	}

	for _, tc := range []struct {
		name       string
		wakeErr    error
		enqueueErr error
		wantRuns   int
		wantWoken  int32
		wantStatus int
	}{
		{name: "TRIG-088 one event wakes the wait and starts the run", wantRuns: 1, wantWoken: 1, wantStatus: http.StatusOK},
		{name: "TRIG-088 a wait that cannot be woken does not block the run", wakeErr: errors.New("down"), wantRuns: 1, wantStatus: http.StatusOK},
		{name: "TRIG-088 a run that cannot be started does not block the wake", enqueueErr: errors.New("down"), wantWoken: 1, wantStatus: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, rec, woken := newServer(t, tc.wakeErr, tc.enqueueErr)

			status, resp := eventDispatchSend(t, srv, `,"event_key":"approval:1"`, nil)

			require.Equal(t, tc.wantStatus, status)
			assert.Len(t, rec.jobIDs(), tc.wantRuns)
			assert.Equal(t, tc.wantWoken, woken.Load())
			assert.Len(t, resp.Results, 2)
		})
	}
}
