//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/danielgtaylor/huma/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

// priorityRecordingLimit is a DispatchPriorityLimit with a configurable cap.
// Items above the cap are rejected with a 402; the call counter confirms the
// gate is consulted per item, not once per request.
type priorityRecordingLimit struct {
	maxPriority int
	calls       atomic.Int64
}

func (p *priorityRecordingLimit) CheckDispatchPriority(_ context.Context, _ string, requested int) error {
	p.calls.Add(1)
	if requested > p.maxPriority {
		return huma.Error402PaymentRequired(fmt.Sprintf("priority %d exceeds cap %d", requested, p.maxPriority))
	}
	return nil
}

// failOnCallLimit trips the gate on a specific call number.
type failOnCallLimit struct {
	failOnCall int64
	calls      atomic.Int64
}

func (f *failOnCallLimit) CheckDispatchPriority(_ context.Context, _ string, _ int) error {
	c := f.calls.Add(1)
	if c == f.failOnCall {
		return huma.Error402PaymentRequired(fmt.Sprintf("priority over cap at call %d", c))
	}
	return nil
}

func newServerWithPriorityLimit(t *testing.T, s APIStore, q *mockQueue, limit DispatchPriorityLimit) *Server {
	t.Helper()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		},
		Store:         s,
		Queue:         q,
		PriorityLimit: limit,
	})
	closeOnCleanup(t, srv)
	return srv
}

func bulkPriorityFixture() (*APIStoreMock, *mockQueue) {
	ms := &APIStoreMock{
		AreJobDependenciesSatisfiedFunc: dependenciesMet,
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
	}
	mq := &mockQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error { return nil }}
	return ms, mq
}

func TestLimitSeam_BulkTrigger_PriorityCheckedPerItem_AllAllowed(t *testing.T) {
	t.Parallel()

	limit := &priorityRecordingLimit{maxPriority: 9}
	ms, mq := bulkPriorityFixture()
	srv := newServerWithPriorityLimit(t, ms, mq, limit)

	body := `{"items":[{"priority":1},{"priority":2},{"priority":3}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", body))
	require.Equal(t, http.StatusCreated, w.Code)
	require.EqualValues(t, 3, limit.calls.Load())
}

func TestLimitSeam_BulkTrigger_ZeroPriorityNotChecked(t *testing.T) {
	t.Parallel()

	limit := &priorityRecordingLimit{maxPriority: 9}
	ms, mq := bulkPriorityFixture()
	srv := newServerWithPriorityLimit(t, ms, mq, limit)

	body := `{"items":[{},{"priority":5},{}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", body))
	require.Equal(t, http.StatusCreated, w.Code)
	require.EqualValues(t, 1, limit.calls.Load())
}

// One over-cap item in a 99-item batch trips the gate and the batch is rejected.
func TestLimitSeam_BulkTrigger_PriorityRejectsSmuggledItem(t *testing.T) {
	t.Parallel()

	limit := &priorityRecordingLimit{maxPriority: 5}
	ms, mq := bulkPriorityFixture()
	srv := newServerWithPriorityLimit(t, ms, mq, limit)

	items := make([]map[string]any, 0, 99)
	for i := range 99 {
		items = append(items, map[string]any{"priority": 1, "idempotency_key": fmt.Sprintf("k-%d", i)})
	}
	items[50]["priority"] = 9
	bodyBytes := mustJSONBytes(t, map[string]any{"items": items})

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", string(bodyBytes)))
	require.Equal(t, http.StatusPaymentRequired, w.Code)
	require.GreaterOrEqual(t, limit.calls.Load(), int64(1))
}

func TestLimitSeam_BulkTrigger_NilLimitAdmitsAnyPriority(t *testing.T) {
	t.Parallel()

	ms, mq := bulkPriorityFixture()
	srv := newTestServer(t, ms, mq, nil)

	body := `{"items":[{"priority":9},{"priority":10}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", body))
	require.Equal(t, http.StatusCreated, w.Code)
}

// The gate is called for every item of a 500-item batch, so a future check-once
// optimization cannot regress the per-item invariant.
func TestLimitSeam_BulkTrigger_LargeBatchGateCalledPerItem(t *testing.T) {
	t.Parallel()

	limit := &priorityRecordingLimit{maxPriority: 100}
	ms, mq := bulkPriorityFixture()
	srv := newServerWithPriorityLimit(t, ms, mq, limit)

	const itemCount = 500
	items := make([]map[string]any, 0, itemCount)
	for i := range itemCount {
		items = append(items, map[string]any{"priority": 5, "idempotency_key": fmt.Sprintf("k-%d", i)})
	}
	bodyBytes := mustJSONBytes(t, map[string]any{"items": items})

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", string(bodyBytes)))
	require.Equal(t, http.StatusCreated, w.Code)
	require.Equal(t, int64(itemCount), limit.calls.Load())
}

func TestLimitSeam_BulkTrigger_FailureAtItemNStopsAtFirstFailure(t *testing.T) {
	t.Parallel()

	limit := &failOnCallLimit{failOnCall: 5}
	ms, mq := bulkPriorityFixture()
	srv := newServerWithPriorityLimit(t, ms, mq, limit)

	items := make([]map[string]any, 0, 10)
	for i := range 10 {
		items = append(items, map[string]any{"priority": 1, "idempotency_key": fmt.Sprintf("k-%d", i)})
	}
	bodyBytes := mustJSONBytes(t, map[string]any{"items": items})

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", string(bodyBytes)))
	require.Equal(t, http.StatusPaymentRequired, w.Code)
	require.EqualValues(t, 5, limit.calls.Load(), "items 0..3 pass, item 4 fails and the loop bails")
}

func TestLimitSeam_BulkTrigger_PerItemErrorReferencesItemIndex(t *testing.T) {
	t.Parallel()

	limit := &priorityRecordingLimit{maxPriority: 5}
	ms, mq := bulkPriorityFixture()
	srv := newServerWithPriorityLimit(t, ms, mq, limit)

	body := `{"items":[{"priority":1},{"priority":2},{"priority":9}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", body))
	require.Equal(t, http.StatusPaymentRequired, w.Code)
	assert.Contains(t, w.Body.String(), "item 2")
}

func TestLimitSeam_BulkTrigger_IdempotencyHitSkipsGate_RUNS028(t *testing.T) {
	t.Parallel()

	existingRun := &domain.JobRun{ID: "existing-run", Status: domain.RunStateCompleted}
	limit := &priorityRecordingLimit{maxPriority: 1}
	ms := &APIStoreMock{
		AreJobDependenciesSatisfiedFunc: dependenciesMet,
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
		GetRunByIdempotencyKeyFunc: func(_ context.Context, _ string, key string) (*domain.JobRun, error) {
			if key == "cached" {
				return existingRun, nil
			}
			return nil, nil
		},
	}
	mq := &mockQueue{enqueueFn: func(_ context.Context, _ *domain.JobRun) error { return nil }}
	srv := newServerWithPriorityLimit(t, ms, mq, limit)

	// Item 0 is a cached idempotency hit with priority 9 and must not be
	// checked. Item 1 is fresh with priority 1 and must be checked and pass.
	body := `{"items":[{"priority":9,"idempotency_key":"cached"},{"priority":1,"idempotency_key":"fresh"}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-123/trigger/bulk", body))
	require.Equal(t, http.StatusCreated, w.Code)
	require.EqualValues(t, 1, limit.calls.Load())
}

type erroringLimit struct{ err error }

func (e erroringLimit) CheckDispatchPriority(context.Context, string, int) error { return e.err }

// A status error from a seam reaches the caller unchanged; any other error is
// logged and answered as a generic 500 so a limit store never leaks.
func TestLimitSeam_ErrorMapping(t *testing.T) {
	t.Parallel()

	statusErr := huma.Error402PaymentRequired("over the cap")
	require.Same(t, statusErr, limitSeamError("test", statusErr))

	mapped := limitSeamError("test", errors.New("redis: connection refused"))
	var se huma.StatusError
	require.ErrorAs(t, mapped, &se)
	require.Equal(t, http.StatusInternalServerError, se.GetStatus())
	require.NotContains(t, mapped.Error(), "redis")
}

func TestLimitSeam_TriggerDispatchPriority(t *testing.T) {
	t.Parallel()

	t.Run("nil limit admits", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, (&Server{}).checkTriggerDispatchPriority(context.Background(), "proj-1", 10))
	})

	t.Run("zero priority skips the limit", func(t *testing.T) {
		t.Parallel()
		limit := &priorityRecordingLimit{maxPriority: 0}
		srv := &Server{priorityLimit: limit}
		require.NoError(t, srv.checkTriggerDispatchPriority(context.Background(), "proj-1", 0))
		require.Zero(t, limit.calls.Load())
	})

	t.Run("status error passes through", func(t *testing.T) {
		t.Parallel()
		srv := &Server{priorityLimit: &priorityRecordingLimit{maxPriority: 1}}
		err := srv.checkTriggerDispatchPriority(context.Background(), "proj-1", 9)
		var se huma.StatusError
		require.ErrorAs(t, err, &se)
		require.Equal(t, http.StatusPaymentRequired, se.GetStatus())
	})

	t.Run("plain error becomes 500", func(t *testing.T) {
		t.Parallel()
		srv := &Server{priorityLimit: erroringLimit{err: errors.New("store down")}}
		err := srv.checkTriggerDispatchPriority(context.Background(), "proj-1", 9)
		var se huma.StatusError
		require.ErrorAs(t, err, &se)
		require.Equal(t, http.StatusInternalServerError, se.GetStatus())
	})
}
