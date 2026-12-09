package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-abc/idempotency-key", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Contains(
		t, w.Body.String(), `"status":"reset"`)
}

func TestHandleResetIdempotencyKey_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: runInOneProject,
		ResetRunIdempotencyKeyFunc: func(_ context.Context, _ store.TenantScope, _ string) error {
			return store.ErrRunNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-missing/idempotency-key", ""))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestHandleRescheduleRun_Success(t *testing.T) {
	t.Parallel()
	scheduledAt := time.Now().Add(1 * time.Hour).Truncate(time.Second)
	ms := &APIStoreMock{
		RescheduleRunFunc: func(_ context.Context, _ store.TenantScope, runID string, at time.Time, _ json.RawMessage) error {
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
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-r1/reschedule", body))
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
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-gone/reschedule", body))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestHandleRescheduleRun_InvalidBody(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{}
	srv := newTestServer(t, ms, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-x/reschedule", ""))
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
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk", body))
	require.Equal(t, http.StatusCreated,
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?triggered_by=api", "", "proj-1"))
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?execution_mode=http", "", "proj-1"))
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?execution_mode=invalid", "", "proj-1"))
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Nil(t, capturedMode)
}

func TestHandleListRuns_StatusesMultiValueFiltersResults_Unit(t *testing.T) {
	t.Parallel()

	var capturedStatus *domain.RunStateName
	ms := &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, status *domain.RunStateName, _, _, _, _ *string, _ json.RawMessage, _ *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			capturedStatus = status
			return []domain.JobRun{
				{ID: "run-failed", Status: domain.RunStateFailed, CreatedAt: time.Now().Add(-time.Minute)},
				{ID: "run-timed-out", Status: domain.RunStateTimedOut, CreatedAt: time.Now().Add(-2 * time.Minute)},
				{ID: "run-completed", Status: domain.RunStateCompleted, CreatedAt: time.Now().Add(-3 * time.Minute)},
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?statuses[]=failed&statuses[]=timed_out", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Nil(t, capturedStatus)
	require.Empty(t,
		ms.ListRunsByTagCalls())

	var resp struct {
		Data []domain.JobRun `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.Len(t,
		resp.Data, 2)
	require.False(t, resp.Data[0].
		ID != "run-failed" ||
		resp.Data[1].ID != "run-timed-out",
	)
}

func TestHandleListRuns_TagFilterComposesWithExecutionMode(t *testing.T) {
	t.Parallel()

	var capturedMode *domain.ExecutionMode
	ms := &APIStoreMock{
		ListRunsByProjectFunc: func(_ context.Context, _ string, _ *domain.RunStateName, _, _, _, _ *string, _ json.RawMessage, executionMode *domain.ExecutionMode, _ *domain.FailureReason, _ int, _ *domain.PageCursor) ([]domain.JobRun, error) {
			capturedMode = executionMode
			return []domain.JobRun{
				{ID: "run-infra", Status: domain.RunStateFailed, Tags: map[string]string{"team": "infra"}, CreatedAt: time.Now().Add(-time.Minute)},
				{ID: "run-app", Status: domain.RunStateFailed, Tags: map[string]string{"team": "app"}, CreatedAt: time.Now().Add(-2 * time.Minute)},
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?tag_key=team&tag_value=infra&execution_mode=worker", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.False(t, capturedMode ==
		nil || *capturedMode !=
		domain.
			ExecutionModeWorker,
	)
	require.Empty(t,
		ms.ListRunsByTagCalls())

	var resp struct {
		Data []domain.JobRun `json:"data"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	require.False(t, len(resp.Data) != 1 || resp.
		Data[0].ID != "run-infra",
	)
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
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk", body))
	require.Equal(t, http.StatusCreated,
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
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger", body))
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
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/job-1/trigger/bulk", body))
	require.Equal(t, http.StatusCreated,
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
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/jobs/", body))
	require.Equal(t, http.StatusCreated,
		w.Code,
	)
	require.NotNil(t, created)
	require.Equal(t, 5, created.MaxConcurrencyPerKey)
}

func TestParseBracketParam(t *testing.T) {
	t.Parallel()

	tests := []struct {
		param  string
		prefix string
		wantK  string
		wantOK bool
	}{
		{"metadata[env]", "metadata", "env", true},
		{"metadata[customer_id]", "metadata", "customer_id", true},
		{"tags[team]", "tags", "team", true},
		{"metadata[]", "metadata", "", false},
		{"metadata", "metadata", "", false},
		{"other[key]", "metadata", "", false},
		{"metadata[key", "metadata", "", false},
		{"status", "metadata", "", false},
	}

	for _, tt := range tests {
		t.Run(tt.param, func(t *testing.T) {
			t.Parallel()
			k, ok := parseBracketParam(tt.param, tt.prefix)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantK, k)
		})
	}
}

func TestHandlePauseRun_HTTPRun_CanBePaused_RUNS162(t *testing.T) {
	t.Parallel()

	getCalls := 0
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			getCalls++
			if getCalls == 1 {
				return &domain.JobRun{ProjectID: "proj-1", ID: id, Status: domain.RunStateRunning, ExecutionMode: domain.ExecutionModeHTTP}, nil
			}
			return &domain.JobRun{ProjectID: "proj-1", ID: id, Status: domain.RunStatePaused, ExecutionMode: domain.ExecutionModeHTTP}, nil
		},
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _, _ domain.RunStateName, _ map[string]any) error {
			return nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-1/pause", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandlePauseRun_AlreadyPaused(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, Status: domain.RunStatePaused, ExecutionMode: domain.ExecutionModeHTTP}, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-1/pause", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandlePauseRun_TerminalRun_RUNS163(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, Status: domain.RunStateCompleted, ExecutionMode: domain.ExecutionModeHTTP}, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-1/pause", ""))
	require.Equal(t, http.StatusConflict,
		w.
			Code)
}

func TestHandleResumeRun_RequeuesRun_RUNS164(t *testing.T) {
	t.Parallel()

	getCalls := 0
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			getCalls++
			if getCalls == 1 {
				return &domain.JobRun{ProjectID: "proj-1", ID: id, Status: domain.RunStatePaused, ExecutionMode: domain.ExecutionModeHTTP}, nil
			}
			return &domain.JobRun{ProjectID: "proj-1", ID: id, Status: domain.RunStateQueued, ExecutionMode: domain.ExecutionModeHTTP}, nil
		},
		UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, from, to domain.RunStateName, _ map[string]any) error {
			require.Equal(t, domain.RunStatePaused, from)
			require.Equal(t, domain.RunStateQueued, to)

			return nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-1/resume", ""))
	require.Equal(t, http.StatusOK,
		w.Code)
}

func TestHandleResumeRun_NotPaused_RUNS165(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, Status: domain.RunStateRunning, ExecutionMode: domain.ExecutionModeHTTP}, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-1/resume", ""))
	require.Equal(t, http.StatusConflict,
		w.
			Code)
}

func TestHandleRestartRun_WrongStatus_Rejected(t *testing.T) {
	t.Parallel()

	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, Status: domain.RunStateCompleted, ExecutionMode: domain.ExecutionModeHTTP}, nil
		},
	}

	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-1/restart", `{}`))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}

func TestIsRestartableRunStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		status domain.RunStateName
		want   bool
	}{
		{name: "running", status: domain.RunStateRunning, want: true},
		{name: "paused", status: domain.RunStatePaused, want: true},
		{name: "completed", status: domain.RunStateCompleted, want: false},
		{name: "failed", status: domain.RunStateFailed, want: false},
		{name: "queued", status: domain.RunStateQueued, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, isRestartableRunStatus(tt.status))
		})
	}
}

func TestHandleResumeRun_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, _ string) (*domain.JobRun, error) {
			return nil, store.ErrRunNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-gone/resume", ""))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
}

func TestHandleResumeRun_AlreadyQueued(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, Status: domain.RunStateQueued}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-1/resume", ""))
	require.Equal(t, http.StatusConflict,
		w.
			Code)
}

func TestHandlePauseRun_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, _ string) (*domain.JobRun, error) {
			return nil, store.ErrRunNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-gone/pause", ""))
	require.Equal(t, http.StatusNotFound,
		w.Code,
	)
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?failure_reason=unreachable", "", "proj-1"))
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
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs", "", "proj-1"))
	require.Equal(t, http.StatusOK,
		w.Code)
	require.Nil(t, captured)
}

func TestHandleListRuns_FailureReasonFilterInvalid(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v1/runs?failure_reason=timeout", "", "proj-1"))
	require.Equal(t, http.StatusBadRequest,
		w.
			Code)
}
