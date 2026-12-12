package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

var waitFilterCases = []struct {
	name    string
	filter  string
	payload string
	match   bool
}{
	{"an equal field", `{"eq":[["type","deploy"]]}`, `{"type":"deploy"}`, true},
	{"another value", `{"eq":[["type","deploy"]]}`, `{"type":"build"}`, false},
	{"an excluded value", `{"ne":[["env","test"]]}`, `{"env":"test"}`, false},
	{"a nested field that is there", `{"has":["order.id"]}`, `{"order":{"id":7}}`, true},
	{"a nested field that is missing", `{"has":["order.id"]}`, `{"order":{}}`, false},
	{"a payload that is not an object", `{"has":["order"]}`, `[1]`, false},
}

func waitFilterTrigger(id, key, filter string) *domain.EventTrigger {
	trigger := &domain.EventTrigger{
		ID: id, EventKey: key, ProjectID: "proj-1",
		Status: domain.EventTriggerStatusWaiting, RequestedAt: time.Now(),
	}
	if filter != "" {
		trigger.FilterExpr = json.RawMessage(filter)
	}
	return trigger
}

// sendToWait sends payload to a wait carrying filter and reports whether the
// wait received it.
func sendToWait(t *testing.T, filter, payload string) (status int, received bool) {
	t.Helper()
	ms := &APIStoreMock{
		GetEventTriggerByEventKeyForProjectFunc: func(_ context.Context, key, _ string) (*domain.EventTrigger, error) {
			return waitFilterTrigger("wait-1", key, filter), nil
		},
		UpdateEventTriggerStatusFromScopedFunc: func(context.Context, store.TenantScope, string, string, string, json.RawMessage, *time.Time, string) error {
			received = true
			return nil
		},
	}
	srv := newEventTriggersTestServer(t, ms, nil)
	req := authedProjectRequest(http.MethodPost, "/v1/events/order:1/send", `{"payload":`+payload+`}`, "proj-1")
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, req)
	return rr.Code, received
}

// startsRun dispatches payload to a subscription carrying filter and reports
// whether its job was started.
func startsRun(t *testing.T, filter, payload string) bool {
	t.Helper()
	es := newTrigEventStore("job-a")
	es.setSubs(trigJobSub("sub-a", "job-a", true, filter))
	rec := &trigRunRecorder{}
	srv := newTestServer(t, es.mock(), rec.queue(), nil)
	rr := httptest.NewRecorder()
	srv.ServeHTTP(rr, authedRequest(http.MethodPost, "/v1/events/dispatch",
		`{"source":"my-source","project_id":"proj-1","payload":`+payload+`}`))
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	return len(rec.jobIDs()) == 1
}

func TestEventWaitFilter_AnswersAsASubscriptionFilterDoes(t *testing.T) {
	t.Parallel()
	for _, tc := range waitFilterCases {
		t.Run("TRIG-076 "+tc.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tc.match, startsRun(t, tc.filter, tc.payload), "event subscription")
			status, received := sendToWait(t, tc.filter, tc.payload)
			assert.Equal(t, tc.match, received, "event wait")
			want := http.StatusOK
			if !tc.match {
				want = http.StatusUnprocessableEntity
			}
			assert.Equal(t, want, status)
		})
	}
}

func TestEventWaitFilter_Dispatch(t *testing.T) {
	t.Parallel()
	es := newTrigEventStore()
	ms := es.mock()
	ms.GetEventTriggerByEventKeyForProjectFunc = func(_ context.Context, key, _ string) (*domain.EventTrigger, error) {
		return waitFilterTrigger("wait-1", key, `{"eq":[["type","build"]]}`), nil
	}
	woken := &atomic.Int32{}
	ms.UpdateEventTriggerStatusFromScopedFunc = func(context.Context, store.TenantScope, string, string, string, json.RawMessage, *time.Time, string) error {
		woken.Add(1)
		return nil
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	t.Run("TRIG-076 a dispatched event the wait's filter rejects is recorded and leaves it waiting", func(t *testing.T) {
		t.Parallel()

		status, resp := eventDispatchSend(t, srv, `,"event_key":"approval:1"`, nil)

		require.Equal(t, http.StatusOK, status)
		require.Len(t, resp.Results, 1)
		assert.Equal(t, domain.InboundEventRejected, resp.Results[0].Result)
		assert.Equal(t, "filter_mismatch", resp.Results[0].Reason)
		assert.Zero(t, woken.Load())
	})
}

func TestEventWaitFilter_SendByPrefix(t *testing.T) {
	t.Parallel()
	var received []string
	ms := &APIStoreMock{
		ListEventTriggersByKeyPrefixFunc: func(context.Context, string, string) ([]domain.EventTrigger, error) {
			return []domain.EventTrigger{
				*waitFilterTrigger("matches", "order:1", `{"eq":[["state","paid"]]}`),
				*waitFilterTrigger("rejects", "order:2", `{"eq":[["state","refunded"]]}`),
				*waitFilterTrigger("unfiltered", "order:3", ""),
			}, nil
		},
		BatchReceiveEventTriggersFunc: func(_ context.Context, _ store.TenantScope, ids []string, _ json.RawMessage, _ time.Time, _ string) ([]string, error) {
			received = ids
			return ids, nil
		},
	}
	srv := newEventTriggersTestServer(t, ms, nil)

	t.Run("TRIG-076 a send by prefix resolves only the waits whose filter matches", func(t *testing.T) {
		t.Parallel()

		rr := httptest.NewRecorder()
		srv.ServeHTTP(rr, authedProjectRequest(http.MethodPost, "/v1/events/prefix/order:/send",
			`{"payload":{"state":"paid"}}`, "proj-1"))

		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		assert.Equal(t, []string{"matches", "unfiltered"}, received)
	})
}

func TestEventWaitFilter_SDKWait(t *testing.T) {
	t.Parallel()
	wait := func(t *testing.T, body string) (*httptest.ResponseRecorder, *domain.EventTrigger) {
		t.Helper()
		var created *domain.EventTrigger
		srv := newSDKWaitEventTestServer(t, &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
			},
			UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				return nil
			},
			CreateEventTriggerFunc: func(_ context.Context, trigger *domain.EventTrigger) error {
				created = trigger
				return nil
			},
		})
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/sdk/v1/runs/run-1/wait-for-event", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+makeSDKRunToken(t, "run-1"))
		rr := httptest.NewRecorder()
		srv.ServeHTTP(rr, req)
		return rr, created
	}

	t.Run("TRIG-076 a run's wait carries the filter it was given", func(t *testing.T) {
		t.Parallel()

		rr, created := wait(t, `{"event_key":"order:1","filter_expr":{"eq":[["state","paid"]]}}`)

		require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
		require.NotNil(t, created)
		assert.JSONEq(t, `{"eq":[["state","paid"]]}`, string(created.FilterExpr))
	})

	t.Run("TRIG-076 a filter that cannot be read is refused when the wait is made", func(t *testing.T) {
		t.Parallel()

		rr, created := wait(t, `{"event_key":"order:1","filter_expr":{"matches":"paid"}}`)

		assert.Equal(t, http.StatusBadRequest, rr.Code, rr.Body.String())
		assert.Nil(t, created)
	})
}

func TestEventWaitFilter_WorkflowStepDefinition(t *testing.T) {
	t.Parallel()
	wait := func(filter string) []workflowStepRequest {
		return []workflowStepRequest{{
			StepRef: "wait", StepType: domain.WorkflowStepTypeWaitForEvent, EventKey: "order:1",
			EventFilterExpr: json.RawMessage(filter),
		}}
	}

	t.Run("TRIG-076 a wait_for_event step takes a filter", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, strictURLServer().validateWorkflowSteps(t.Context(), wait(`{"has":["state"]}`)))
		steps := workflowStepsFromRequests(wait(`{"has":["state"]}`))
		require.Len(t, steps, 1)
		assert.JSONEq(t, `{"has":["state"]}`, string(steps[0].EventFilterExpr))
	})

	t.Run("TRIG-076 a filter that cannot be read is refused with the definition", func(t *testing.T) {
		t.Parallel()
		require.ErrorContains(t, strictURLServer().validateWorkflowSteps(t.Context(), wait(`{"matches":"paid"}`)), "invalid event_filter_expr")
	})

	t.Run("TRIG-076 a filter on a step that waits for no event is refused", func(t *testing.T) {
		t.Parallel()
		err := strictURLServer().validateWorkflowSteps(t.Context(), []workflowStepRequest{{
			StepRef: "run", JobID: "job-1", EventFilterExpr: json.RawMessage(`{"has":["state"]}`),
		}})
		require.ErrorContains(t, err, "only allowed on a wait_for_event step")
	})
}
