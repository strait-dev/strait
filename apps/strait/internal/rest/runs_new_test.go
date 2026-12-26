package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// runInOneProject answers the lookup a run handler makes before it writes.
func runInOneProject(_ context.Context, id string) (*domain.JobRun, error) {
	return &domain.JobRun{ID: id, ProjectID: "proj-1"}, nil
}

func TestHandleResetIdempotencyKey_Success(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: runInOneProject,
		ResetRunIdempotencyKeyFunc: func(_ context.Context, _ store.TenantScope, runID string) error {
			require.Equal(t, "run-abc", runID)

			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v2/runs/run-abc/idempotency-key", "", "proj-1"))
	require.Equal(t, http.StatusNoContent,
		w.Code)
	require.Empty(t, w.Body.String())
}

func TestHandleResetIdempotencyKey_NotEligible(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: runInOneProject,
		ResetRunIdempotencyKeyFunc: func(_ context.Context, _ store.TenantScope, _ string) error {
			return store.ErrRunNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodDelete, "/v2/runs/run-missing/idempotency-key", "", "proj-1"))
	require.Equal(t, http.StatusConflict,
		w.Code,
	)
}

func TestHandleRescheduleRun_Success(t *testing.T) {
	t.Parallel()
	scheduledAt := time.Now().Add(1 * time.Hour).Truncate(time.Second)
	ms := &APIStoreMock{
		RescheduleRunFunc: func(_ context.Context, _ store.TenantScope, runID string, _ time.Time, _ json.RawMessage) error {
			require.Equal(t, "run-r1", runID)

			return nil
		},
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{
				ID:          id,
				JobID:       "job-1",
				ProjectID:   "proj-1",
				Status:      domain.RunStateScheduled,
				ScheduledAt: &scheduledAt,
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	body := `{"scheduled_at":"` + scheduledAt.Format(time.RFC3339) + `"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/run-r1/reschedule", body, "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Contains(
		t, w.Body.String(), "run-r1")
}

func TestHandleRescheduleRun_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, _ string) (*domain.JobRun, error) {
			return nil, store.ErrRunNotFound
		},
		RescheduleRunFunc: func(_ context.Context, _ store.TenantScope, _ string, _ time.Time, _ json.RawMessage) error {
			return store.ErrRunNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	body := `{"scheduled_at":"` + time.Now().Add(time.Hour).Format(time.RFC3339) + `"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, "/v2/runs/run-gone/reschedule", body, "proj-1"))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestHandleRescheduleRun_InvalidBody(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/runs/run-x/reschedule", ""))
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleBulkTrigger_WithTTL(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var enqueuedRuns []*domain.JobRun

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
		AreJobDependenciesSatisfiedFunc: func(_ context.Context, _ *domain.JobRun) (bool, error) {
			return true, nil
		},
	}
	mq := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			mu.Lock()
			enqueuedRuns = append(enqueuedRuns, run)
			mu.Unlock()
			return nil
		},
	}
	srv := newTestServer(t, ms, mq, nil)

	body := `{"items":[{"ttl_secs":120}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/job-1/bulk-trigger", body))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t,
		enqueuedRuns, 1,
	)

	run := enqueuedRuns[0]
	require.NotNil(t, run.ExpiresAt)

	// TTL of 120s means ExpiresAt should be ~120s from now, give generous tolerance.
	diff := time.Until(*run.ExpiresAt)
	require.False(t, diff < 100*time.
		Second ||
		diff > 130*time.Second,
	)
}

func TestHandleListRuns_TriggeredByFilter(t *testing.T) {
	t.Parallel()

	var capturedTriggeredBy *string
	ms := &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, triggeredBy, _ *string, _ json.RawMessage, _ *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			capturedTriggeredBy = triggeredBy
			return []domain.JobRun{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?triggered_by=api", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.NotNil(t, capturedTriggeredBy)
	require.Equal(t, "api", *capturedTriggeredBy)
}

func TestHandleListRuns_ExecutionModeFilter_HTTP(t *testing.T) {
	t.Parallel()

	var capturedMode *domain.ExecutionMode
	ms := &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, _, _ *string, _ json.RawMessage, em *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			capturedMode = em
			return []domain.JobRun{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?dispatch_mode=http", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.False(t, capturedMode ==
		nil || *capturedMode !=
		domain.
			ExecutionModeHTTP,
	)
}

func TestHandleListRuns_ExecutionModeFilter_Invalid(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?dispatch_mode=invalid", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestHandleListRuns_ExecutionModeFilter_NoFilter(t *testing.T) {
	t.Parallel()

	var capturedMode *domain.ExecutionMode
	ms := &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, _, _ *string, _ json.RawMessage, em *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			capturedMode = em
			return []domain.JobRun{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Nil(t, capturedMode)
}

// runFilterStore records the filter the list handler hands to the store. The
// store applies it in SQL, so the handler's contract is that every query
// parameter reaches it in one filter.
type runFilterStore struct {
	*APIStoreMock

	filter store.RunFilter
}

func (s *runFilterStore) ListRunsOfAnyKind(_ context.Context, _ store.TenantScope, filter store.RunFilter) ([]domain.Run, error) {
	s.filter = filter
	return nil, nil
}

func TestHandleListRuns_StatusesMultiValueReachTheStoreAsOneFilter_Unit(t *testing.T) {
	t.Parallel()

	ms := &runFilterStore{APIStoreMock: &APIStoreMock{}}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?statuses[]=timed_out&statuses[]=failed", "", "proj-1"))
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, []domain.RunStateName{domain.RunStateFailed, domain.RunStateTimedOut}, ms.filter.Statuses)
}

func TestHandleListRuns_TagFilterComposesWithDispatchMode(t *testing.T) {
	t.Parallel()

	ms := &runFilterStore{APIStoreMock: &APIStoreMock{}}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?tag_key=team&tag_value=infra&dispatch_mode=worker", "", "proj-1"))
	require.Equal(t, http.StatusOK, w.Code)
	require.Equal(t, "team", ms.filter.TagKey)
	require.Equal(t, new("infra"), ms.filter.TagValue)
	require.Equal(t, domain.ExecutionModeWorker, ms.filter.DispatchMode)
}

func TestHandleBulkTrigger_WithConcurrencyKey(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var enqueuedRuns []*domain.JobRun

	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
		AreJobDependenciesSatisfiedFunc: func(_ context.Context, _ *domain.JobRun) (bool, error) {
			return true, nil
		},
	}
	mq := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			mu.Lock()
			enqueuedRuns = append(enqueuedRuns, run)
			mu.Unlock()
			return nil
		},
	}
	srv := newTestServer(t, ms, mq, nil)

	body := `{"items":[{"concurrency_key":"tenant-42"}]}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/job-1/bulk-trigger", body))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t,
		enqueuedRuns, 1,
	)
	require.Equal(t, "tenant-42",
		enqueuedRuns[0].ConcurrencyKey)
}

func TestHandleTrigger_DefaultRunMetadataMerge(t *testing.T) {
	t.Parallel()
	var enqueued *domain.JobRun
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return &domain.Job{
				ID:                 id,
				ProjectID:          "proj-1",
				Enabled:            true,
				TimeoutSecs:        60,
				DefaultRunMetadata: map[string]string{"env": "prod", "dependency_key": "default-dep"},
			}, nil
		},
		AreJobDependenciesSatisfiedFunc: func(_ context.Context, _ *domain.JobRun) (bool, error) {
			return true, nil
		},
	}
	mq := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = run
			return nil
		},
	}
	srv := newTestServer(t, ms, mq, nil)
	w := httptest.NewRecorder()
	// Payload includes dependency_key which becomes run metadata; it should win over the job default.
	body := `{"payload":{"dependency_key":"user-dep"}}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/job-1/trigger", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.NotNil(t, enqueued)
	require.Equal(t, "prod", enqueued.
		Metadata["env"])
	require.Equal(t, "user-dep", enqueued.
		Metadata["dependency_key"])
}

func TestHandleBulkTrigger_BatchIDSet(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var enqueuedRuns []*domain.JobRun
	ms := &APIStoreMock{
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			return testEnabledJob(id), nil
		},
		AreJobDependenciesSatisfiedFunc: func(_ context.Context, _ *domain.JobRun) (bool, error) {
			return true, nil
		},
	}
	mq := &mockQueue{
		enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			mu.Lock()
			enqueuedRuns = append(enqueuedRuns, run)
			mu.Unlock()
			return nil
		},
	}
	srv := newTestServer(t, ms, mq, nil)
	w := httptest.NewRecorder()
	body := `{"items":[{},{}]}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/job-1/bulk-trigger", body))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t,
		enqueuedRuns, 2,
	)
	require.NotEmpty(t, enqueuedRuns[0].BatchID)
	require.Equal(t, enqueuedRuns[1].BatchID,
		enqueuedRuns[0].BatchID,
	)
}

func TestHandleCreateJob_MaxConcurrencyPerKey(t *testing.T) {
	t.Parallel()
	var created *domain.Job
	ms := &APIStoreMock{
		CreateJobFunc: func(_ context.Context, job *domain.Job) error {
			job.ID = "job-new"
			job.CreatedAt = time.Now()
			job.UpdatedAt = time.Now()
			created = job
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	body := `{
		"project_id": "proj-1",
		"name": "Job with PerKey",
		"slug": "job-per-key",
		"endpoint_url": "https://example.com/callback",
		"max_concurrency_per_key": 5
	}`
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/jobs/", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.NotNil(t, created)
	require.Equal(t, 5, created.MaxConcurrencyPerKey)
}

func TestHandleListRuns_FailureReasonFilter(t *testing.T) {
	t.Parallel()
	var captured *domain.FailureReason
	ms := &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, _, _ *string, _ json.RawMessage, _ *domain.ExecutionMode, failureReason *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			captured = failureReason
			return []domain.JobRun{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?failure_reason=unreachable", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.NotNil(t, captured)
	require.Equal(t, domain.FailureReasonUnreachable, *captured)
}

func TestHandleListRuns_FailureReasonFilterEmpty(t *testing.T) {
	t.Parallel()
	var captured *domain.FailureReason
	ms := &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, _, _ *string, _ json.RawMessage, _ *domain.ExecutionMode, failureReason *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			captured = failureReason
			return []domain.JobRun{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Nil(t, captured)
}

func TestHandleListRuns_FailureReasonFilterInvalid(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs?failure_reason=timeout", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}
