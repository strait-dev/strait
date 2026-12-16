package api

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// workflowKindStore is the store mock with the kind of its runs: a run whose id is in workflows is a code-first
// workflow run.
type workflowKindStore struct {
	*APIStoreMock

	workflows map[string]bool
}

func (s *workflowKindStore) IsWorkflowRun(_ context.Context, _ store.TenantScope, runID string) (bool, error) {
	return s.workflows[runID], nil
}

// The generic run routes move a run as a job: a pause there ends the claim before the step in flight is saved, a
// resume leaves the version hold, a cancel skips the attempt the save checks, and a replay makes a job run of a
// workflow. They refuse a workflow run and name the route that moves it (specs/workflowcall, rule 4).
func TestGenericRunRoutesRefuseWorkflowRuns(t *testing.T) {
	t.Parallel()

	const project = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d"
	cases := []struct {
		name, method, path string
		state              domain.RunStateName
		route              string
	}{
		{"pause", http.MethodPost, "/v1/runs/wf-run/pause", domain.RunStateRunning, "POST /v1/workflow-runs/{runID}/pause"},
		{"resume", http.MethodPost, "/v1/runs/wf-run/resume", domain.RunStatePaused, "POST /v1/workflow-runs/{runID}/resume"},
		{"cancel", http.MethodDelete, "/v1/runs/wf-run", domain.RunStateRunning, "POST /v1/workflow-runs/{runID}/cancel"},
		{"replay", http.MethodPost, "/v1/runs/wf-run/replay", domain.RunStateFailed, "POST /v1/workflows/runs/{runID}/replay"},
		{"dead letter replay", http.MethodPost, "/v1/runs/wf-run/dlq-replay", domain.RunStateDeadLetter, "POST /v1/workflows/runs/{runID}/replay"},
	}
	for _, tc := range cases {
		t.Run(tc.name+" of a workflow run is refused with the workflow route", func(t *testing.T) {
			t.Parallel()
			moves := 0
			ms := &workflowKindStore{
				APIStoreMock: &APIStoreMock{
					GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
						return &domain.JobRun{ID: id, ProjectID: project, JobID: "wf-1", Status: tc.state}, nil
					},
					UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
						moves++
						return nil
					},
				},
				workflows: map[string]bool{"wf-run": true},
			}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(tc.method, tc.path, ""))

			require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			body := decodeAPIError(t, w)
			assert.Equal(t, ErrorCodeConflict, body.Code)
			assert.Equal(t, []string{tc.route}, body.Details)
			assert.Contains(t, body.Message, tc.route)
			assert.Zero(t, moves, "the run does not move")
		})
	}

	t.Run("a job run still pauses", func(t *testing.T) {
		t.Parallel()
		reads := 0
		ms := &workflowKindStore{
			APIStoreMock: &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					reads++
					state := domain.RunStateRunning
					if reads > 1 {
						state = domain.RunStatePaused
					}
					return &domain.JobRun{ID: id, ProjectID: project, Status: state, ExecutionMode: domain.ExecutionModeHTTP}, nil
				},
				UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
					return nil
				},
			},
			workflows: map[string]bool{"wf-run": true},
		}
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/job-run/pause", ""))
		assert.Equal(t, http.StatusOK, w.Code, w.Body.String())
	})
}

// A workflow run is never restarted or rescheduled as a job: the generic routes refuse it, and the run does not move.
func TestRestartAndRescheduleRefuseWorkflowRuns(t *testing.T) {
	t.Parallel()

	const project = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d"
	cases := []struct {
		name, path, body, operation string
		state                       domain.RunStateName
	}{
		{"restart", "/v1/runs/wf-run/restart", "", runOperationRestart, domain.RunStateRunning},
		{"reschedule", "/v1/runs/wf-run/reschedule", `{"scheduled_at": "2030-01-01T00:00:00Z"}`, runOperationReschedule, domain.RunStateQueued},
	}
	for _, tc := range cases {
		t.Run(tc.name+" of a workflow run is refused", func(t *testing.T) {
			t.Parallel()
			moves := 0
			ms := &workflowKindStore{
				APIStoreMock: &APIStoreMock{
					GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
						return &domain.JobRun{ID: id, ProjectID: project, Status: tc.state}, nil
					},
					UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
						moves++
						return nil
					},
					RescheduleRunFunc: func(context.Context, store.TenantScope, string, time.Time, json.RawMessage) error {
						moves++
						return nil
					},
				},
				workflows: map[string]bool{"wf-run": true},
			}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, tc.path, tc.body))

			require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
			body := decodeAPIError(t, w)
			assert.Equal(t, ErrorCodeConflict, body.Code)
			assert.Equal(t, "cannot "+tc.operation+" a workflow run", body.Message)
			assert.Zero(t, moves, "the run does not move")
		})
	}
}

// A bulk cancel cancels the job runs it names and reports each workflow run as failed with the route that cancels
// it; nothing of the workflow run reaches the store's cancel.
func TestBulkCancelRefusesWorkflowRuns(t *testing.T) {
	t.Parallel()

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d")
	srv := &Server{store: &workflowKindStore{APIStoreMock: &APIStoreMock{}, workflows: map[string]bool{"wf-run": true}}}
	runsMap := map[string]*domain.JobRun{
		"job-run": {ID: "job-run", ProjectID: "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d", Status: domain.RunStateQueued},
		"wf-run":  {ID: "wf-run", ProjectID: "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d", Status: domain.RunStateRunning},
	}

	selection := srv.selectBulkCancelableRuns(ctx, []string{"job-run", "wf-run"}, runsMap)
	assert.Equal(t, []string{"job-run"}, selection.cancelableIDs)
	assert.Equal(t, 1, selection.failed)
	require.Len(t, selection.results, 1)
	assert.Equal(t, "wf-run", selection.results[0].ID)
	assert.Equal(t, wordFailed, selection.results[0].Status)
	assert.Equal(t, "cannot cancel a workflow run here: use POST /v1/workflow-runs/{runID}/cancel", selection.results[0].Error)
}

// A bulk replay, of any terminal run or of dead letters, makes no job run of a workflow run.
func TestBulkReplaysRefuseWorkflowRuns(t *testing.T) {
	t.Parallel()

	const project = "0193d8a4-7d4a-7cc0-8a3e-5b0c4e1f2a6d"
	ms := &workflowKindStore{
		APIStoreMock: &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: project, JobID: "wf-1", Status: domain.RunStateDeadLetter}, nil
			},
		},
		workflows: map[string]bool{"wf-run": true},
	}
	srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})
	ctx := context.WithValue(context.Background(), ctxProjectIDKey, project)

	for name, replay := range map[string]func(context.Context, string) (*domain.JobRun, error){
		"bulk replay":             srv.bulkReplayRun,
		"bulk dead letter replay": srv.bulkReplayDeadLetterRun,
	} {
		run, err := replay(ctx, "wf-run")
		assert.Nil(t, run, name)
		require.Error(t, err, name)
		assert.Equal(t, "cannot replay a workflow run here: use POST /v1/workflows/runs/{runID}/replay", err.Error(), name)
	}
}
