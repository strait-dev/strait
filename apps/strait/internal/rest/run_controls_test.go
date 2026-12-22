package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/runs"
	"strait/internal/store"
)

// controlCall is one call of the controls of runs.
type controlCall struct {
	operation            runs.Operation
	project, environment string
	runIDs               []string
	reason               string
	replay               runs.ReplayRequest
}

// fakeRunControls answers every control with what its fields hold and keeps the calls.
type fakeRunControls struct {
	outcome runs.Outcome
	replay  runs.Replay
	err     error
	// items answers a run of a bulk request, by its id.
	items map[string]error

	mu    sync.Mutex
	calls []controlCall
}

var _ RunControls = (*fakeRunControls)(nil)

func (f *fakeRunControls) Cancel(_ context.Context, scope store.TenantScope, runID string, by runs.Request) (runs.Outcome, error) {
	f.record(scope, controlCall{operation: runs.OperationCancel, runIDs: []string{runID}, reason: by.CancelReason()})
	return f.outcome, f.err
}

func (f *fakeRunControls) Pause(_ context.Context, scope store.TenantScope, runID string, _ runs.Request) (runs.Outcome, error) {
	f.record(scope, controlCall{operation: runs.OperationPause, runIDs: []string{runID}})
	return f.outcome, f.err
}

func (f *fakeRunControls) Resume(_ context.Context, scope store.TenantScope, runID string, _ runs.Request) (runs.Outcome, error) {
	f.record(scope, controlCall{operation: runs.OperationResume, runIDs: []string{runID}})
	return f.outcome, f.err
}

func (f *fakeRunControls) Replay(_ context.Context, scope store.TenantScope, runID string, req runs.ReplayRequest) (runs.Replay, error) {
	f.record(scope, controlCall{operation: runs.OperationReplay, runIDs: []string{runID}, replay: req})
	return f.replay, f.err
}

func (f *fakeRunControls) CancelAll(_ context.Context, scope store.TenantScope, ids []string, by runs.Request) ([]runs.BulkCancel, error) {
	f.record(scope, controlCall{operation: runs.OperationCancel, runIDs: ids, reason: by.CancelReason()})
	return lo.Map(ids, func(id string, _ int) runs.BulkCancel {
		err := f.items[id]
		return runs.BulkCancel{RunID: id, Kind: domain.RunKindJob, Changed: err == nil, Err: err}
	}), f.err
}

func (f *fakeRunControls) ReplayAll(_ context.Context, scope store.TenantScope, ids []string, req runs.ReplayRequest) ([]runs.BulkReplay, error) {
	f.record(scope, controlCall{operation: runs.OperationReplay, runIDs: ids, replay: req})
	return lo.Map(ids, func(id string, _ int) runs.BulkReplay {
		answer := runs.BulkReplay{Kind: domain.RunKindJob, OriginalID: id, Err: f.items[id]}
		if answer.Err == nil {
			answer.RunID = "replay-of-" + id
		}
		return answer
	}), f.err
}

func (f *fakeRunControls) record(scope store.TenantScope, call controlCall) {
	f.mu.Lock()
	defer f.mu.Unlock()
	call.project, call.environment = scope.ProjectID(), tenantEnvironmentID(scope)
	f.calls = append(f.calls, call)
}

func (f *fakeRunControls) made() []controlCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

// newControlServer serves a project with one running job run over the given controls.
func newControlServer(t *testing.T, controls RunControls) *Server {
	t.Helper()
	srv := newTestServer(t, &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning}, nil
		},
	}, &mockQueue{}, nil)
	srv.runControls = controls
	return srv
}

func postRun(t *testing.T, srv *Server, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodPost, path, body, "proj-1"))
	return w
}

// TestRunControlRefusals is how each refusal of the runs module reads on the wire, the same for every operation. A
// conflict tells the caller that the run cannot make the move, so clients do not send it again; a database that failed
// says nothing about the run.
func TestRunControlRefusals(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		err    error
		status int
		want   APIError
	}{
		{"REST-255 REST-515 the database failed", errors.New("connection reset by peer"), http.StatusInternalServerError, APIError{Code: ErrorCodeInternalError}},
		{"REST-515 the run moved meanwhile", store.ErrRunConflict, http.StatusConflict, APIError{Code: ErrorCodeInvalidRunStatus}},
		{"REST-253 REST-516 the pipeline run moved meanwhile", store.ErrPipelineRunStatusConflict, http.StatusConflict, APIError{Code: ErrorCodeInvalidRunStatus}},
		{
			"RUNS-155 the status does not allow it", &runs.InvalidStatusError{Status: domain.RunStateCompleted, Operation: runs.OperationCancel},
			http.StatusConflict,
			APIError{Code: ErrorCodeInvalidRunStatus, RunStatus: "completed", Operation: "cancel"},
		},
		{"the kind does not support it", runs.ErrNotSupportedByKind, http.StatusUnprocessableEntity, APIError{Code: ErrorCodeNotSupportedForKind}},
		{"WFL-105 no such run in the scope", store.ErrRunNotFound, http.StatusNotFound, APIError{Code: ErrorCodeNotFound}},
		{"the job of the run is elsewhere", runs.ErrRunTargetOutOfReach, http.StatusForbidden, APIError{Code: ErrorCodeForbidden}},
		{"a dead letter was replayed before", &runs.AlreadyReplayedError{ReplayID: "run-9"}, http.StatusConflict, APIError{Code: ErrorCodeConflict, ReplayRunID: "run-9"}},
		{"RUNS-158 a longer reason", runs.ErrReasonTooLong, http.StatusBadRequest, APIError{Code: ErrorCodeBadRequest}},
		{"the job is disabled", runs.ErrReplayTargetDisabled, http.StatusConflict, APIError{Code: ErrorCodeConflict}},
		{"a quota is used up", runs.ErrQueuedRunLimit, http.StatusTooManyRequests, APIError{Code: ErrorCodeRateLimited}},
		{"the cost budget of the day is used up", runs.ErrCostBudget, http.StatusTooManyRequests, APIError{Code: ErrorCodeRateLimited}},
		{"the queue throttles", &queue.ThrottledError{ProjectID: "proj-1", RetryAfter: time.Second}, http.StatusTooManyRequests, APIError{Code: ErrorCodeEnqueueThrottled}},
	} {
		for _, operation := range []struct{ name, body string }{
			{"cancel", ""}, {"pause", ""}, {"resume", ""}, {"replay", `{"from":"start"}`},
		} {
			t.Run(tc.name+"/"+operation.name, func(t *testing.T) {
				t.Parallel()
				srv := newControlServer(t, &fakeRunControls{err: fmt.Errorf("layer: %w", tc.err)})

				w := postRun(t, srv, "/v2/runs/run-1/"+operation.name, operation.body)

				require.Equal(t, tc.status, w.Code, w.Body.String())
				var answer ErrorResponse
				require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
				assert.NotContains(t, answer.Error.Message, "layer:", "the cause stays in the log")
				assert.Equal(t, tc.want, APIError{
					Code: answer.Error.Code, RunStatus: answer.Error.RunStatus, Operation: answer.Error.Operation, ReplayRunID: answer.Error.ReplayRunID,
				})
			})
		}
	}
}

func TestRunCancelReason(t *testing.T) {
	t.Parallel()

	longest := strings.Repeat("é", runs.MaxReasonLen)
	for _, tc := range []struct {
		name, body string
		status     int
		stored     string
	}{
		{"no body stores the default text", "", http.StatusOK, runs.DefaultCancelReason},
		{"an empty object stores the default text", `{}`, http.StatusOK, runs.DefaultCancelReason},
		{"a blank reason stores the default text", `{"reason":"  "}`, http.StatusOK, runs.DefaultCancelReason},
		{"a reason is stored", `{"reason":"duplicate order"}`, http.StatusOK, "duplicate order"},
		{"a reason of the longest length is stored", `{"reason":"` + longest + `"}`, http.StatusOK, longest},
		{"a reason that is not text is refused", `{"reason":7}`, http.StatusBadRequest, ""},
	} {
		t.Run("RUNS-158 "+tc.name, func(t *testing.T) {
			t.Parallel()
			controls := &fakeRunControls{outcome: runs.Outcome{RunID: "run-1", Kind: domain.RunKindJob, Changed: true}}

			w := postRun(t, newControlServer(t, controls), "/v2/runs/run-1/cancel", tc.body)

			require.Equal(t, tc.status, w.Code, w.Body.String())
			if tc.status != http.StatusOK {
				assert.Empty(t, controls.made(), "a refused reason changes nothing")
				return
			}
			calls := controls.made()
			require.Len(t, calls, 1)
			assert.Equal(t, tc.stored, calls[0].reason)
			assert.Equal(t, "proj-1", calls[0].project)
		})
	}
}

func TestRunControlAnswersWithTheRun(t *testing.T) {
	t.Parallel()
	srv := newControlServer(t, &fakeRunControls{outcome: runs.Outcome{
		RunID: "run-1", Kind: domain.RunKindWorkflow, From: domain.RunStateRunning, To: domain.RunStateRunning, PauseRequested: true, Below: 2,
	}})

	w := postRun(t, srv, "/v2/runs/run-1/pause", "")

	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var answer map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
	assert.Equal(t, "run-1", answer["id"])
	assert.Equal(t, "running", answer["status"])
	assert.Equal(t, true, answer["pause_requested"])
	assert.InDelta(t, 2, answer["children_canceled"], 0)
}

// TestRunControlsCarryTheEnvironmentOfTheKey holds the reach of a key: the runs module finds a run in the scope it is
// given, so each control has to hand it the environment of the key.
func TestRunControlsCarryTheEnvironmentOfTheKey(t *testing.T) {
	t.Parallel()
	const prod = "env-prod"
	for name, call := range map[string]func(context.Context, *Server) error{
		"cancel": func(ctx context.Context, s *Server) error {
			_, err := s.handleCancelRun(ctx, &CancelRunInput{RunID: "run-1"})
			return err
		},
		"pause": func(ctx context.Context, s *Server) error {
			_, err := s.handlePauseRun(ctx, &RunControlInput{RunID: "run-1"})
			return err
		},
		"resume": func(ctx context.Context, s *Server) error {
			_, err := s.handleResumeRun(ctx, &RunControlInput{RunID: "run-1"})
			return err
		},
		"bulk cancel": func(ctx context.Context, s *Server) error {
			_, err := s.handleBulkCancelRuns(ctx, &BulkCancelRunsInput{Body: BulkCancelRunsRequest{RunIDs: []string{"run-1"}}})
			return err
		},
		"bulk replay": func(ctx context.Context, s *Server) error {
			_, err := s.handleBulkReplayRuns(ctx, &BulkReplayRunsInput{Body: BulkReplayRunsRequest{RunIDs: []string{"run-1"}, From: "start"}})
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			controls := &fakeRunControls{}
			srv := newControlServer(t, controls)
			mustBe[*APIStoreMock](t, srv.store).GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: prod, Enabled: true}, nil
			}

			require.NoError(t, call(envScopedRunCtx(), srv))

			calls := controls.made()
			require.Len(t, calls, 1)
			assert.Equal(t, "proj-1", calls[0].project)
			assert.Equal(t, prod, calls[0].environment)
		})
	}
}

func TestBulkRunControlsAnswerForEachRun(t *testing.T) {
	t.Parallel()
	newBulk := func(t *testing.T) *Server {
		t.Helper()
		return newControlServer(t, &fakeRunControls{items: map[string]error{
			"ended":    &runs.InvalidStatusError{Status: domain.RunStateCompleted, Operation: runs.OperationCancel},
			"missing":  store.ErrRunNotFound,
			"replayed": &runs.AlreadyReplayedError{ReplayID: "run-9"},
			"broken":   errors.New("secret-host refused"),
		}})
	}

	t.Run("RUNS-161 a bulk cancel", func(t *testing.T) {
		t.Parallel()
		w := postRun(t, newBulk(t), "/v2/runs/bulk-cancel", `{"run_ids":["a","ended","missing","broken"]}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var answer BulkCancelResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
		assert.Equal(t, []string{"canceled", "skipped", "failed", "failed"}, lo.Map(answer.Results, func(r BulkCancelResult, _ int) string { return r.Status }))
		assert.Equal(t, []int{4, 1, 1, 2}, []int{answer.Total, answer.Canceled, answer.Skipped, answer.Failed})
		assert.Equal(t, ErrorCodeNotFound, answer.Results[2].Error.Code)
		assert.NotContains(t, w.Body.String(), "secret-host", "DOM-089 the cause stays in the log")
	})

	t.Run("RUNS-189 a bulk replay, with the first replay of a dead letter", func(t *testing.T) {
		t.Parallel()
		w := postRun(t, newBulk(t), "/v2/runs/bulk-replay", `{"from":"start","run_ids":["a","replayed","missing"]}`)

		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var answer BulkReplayResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &answer))
		assert.Equal(t, []string{"replayed", "skipped", "failed"}, lo.Map(answer.Results, func(r BulkReplayResult, _ int) string { return r.Status }))
		assert.Equal(t, []string{"replay-of-a", "run-9", ""}, lo.Map(answer.Results, func(r BulkReplayResult, _ int) string { return r.ReplayRunID }))
	})

	for name, body := range map[string]string{
		"neither ids nor a filter": `{}`,
		"both":                     `{"run_ids":["a"],"filter":{"triggered_by":"api"}}`,
		"an empty filter":          `{"filter":{}}`,
		"too many runs":            `{"run_ids":["` + strings.Repeat(`a","`, maxBulkRuns) + `b"]}`,
	} {
		t.Run("a bulk cancel with "+name+" is refused", func(t *testing.T) {
			t.Parallel()
			w := postRun(t, newBulk(t), "/v2/runs/bulk-cancel", body)
			assert.Equal(t, http.StatusUnprocessableEntity, w.Code, w.Body.String())
		})
	}
}

// TestBulkCancelByFilterNamesAJobOfTheKeysEnvironment holds the reach of a key of one environment in a cancel by
// filter: without a job the filter would match runs of the whole project.
func TestBulkCancelByFilterNamesAJobOfTheKeysEnvironment(t *testing.T) {
	t.Parallel()
	srv := newControlServer(t, &fakeRunControls{})
	ms := mustBe[*APIStoreMock](t, srv.store)
	ms.GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) {
		return &domain.Job{ID: id, ProjectID: "proj-1", EnvironmentID: "env-staging"}, nil
	}
	ms.SetListRunsFunc(func(context.Context, store.TenantScope, store.RunFilter) ([]domain.Run, error) { return nil, nil })
	cancel := func(filter BulkCancelFilter) error {
		_, err := srv.handleBulkCancelRuns(envScopedRunCtx(), &BulkCancelRunsInput{Body: BulkCancelRunsRequest{Filter: &filter}})
		return err
	}

	assert.True(t, isHumaStatusError(cancel(BulkCancelFilter{Status: domain.RunStateQueued}), http.StatusForbidden))
	assert.True(t, isHumaStatusError(cancel(BulkCancelFilter{JobID: "job-1"}), http.StatusNotFound))
}

// TestRunErrorChainStaysOutOfAnswers holds DOM-089 for the read of a run.
func TestRunErrorChainStaysOutOfAnswers(t *testing.T) {
	t.Parallel()

	const marker = "pg-host-10.0.0.7-secret-chain-marker"
	chain := errors.New(marker)
	for range 1000 {
		chain = fmt.Errorf("layer: %w", chain)
	}
	srv := newTestServer(t, &APIStoreMock{
		GetRunFunc: func(context.Context, string) (*domain.JobRun, error) { return nil, chain },
	}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/runs/run-1", "", "proj-1"))

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.NotContains(t, w.Body.String(), marker, "DOM-089 the cause chain is not serialized to the client")
	assert.NotContains(t, w.Body.String(), "layer:")
}
