package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

var runsTerminalStatuses = []domain.RunStateName{
	domain.RunStateCompleted,
	domain.RunStateFailed,
	domain.RunStateTimedOut,
	domain.RunStateExpired,
	domain.RunStateDeadLetter,
}

func TestRunsCancelOfAnEndedRun(t *testing.T) {
	t.Parallel()

	cancel := func(t *testing.T, status domain.RunStateName) (*httptest.ResponseRecorder, int32) {
		t.Helper()
		var moves atomic.Int32
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: status}, nil
			},
			UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				moves.Add(1)
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-1", ""))
		return w, moves.Load()
	}

	for _, status := range runsTerminalStatuses {
		t.Run("RUNS-153 cancel of a "+string(status)+" run is rejected and changes nothing", func(t *testing.T) {
			t.Parallel()

			w, moves := cancel(t, status)

			require.Equal(t, http.StatusConflict, w.Code, "body: %s", w.Body.String())
			var body ErrorResponse
			require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
			assert.Equal(t, ErrorCodeInvalidRunState, body.Error.Code)
			assert.Equal(t, string(status), body.Error.State)
			assert.Equal(t, "cancel", body.Error.Operation)
			assert.Zero(t, moves, "no state move for an ended run")
		})
	}

	t.Run("RUNS-154 a second cancel returns the canceled run and moves nothing", func(t *testing.T) {
		t.Parallel()

		w, moves := cancel(t, domain.RunStateCanceled)

		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		var run domain.JobRun
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &run))
		assert.Equal(t, domain.RunStateCanceled, run.Status)
		assert.Zero(t, moves)
	})

	t.Run("RUNS-154 a cancel that loses to another cancel returns the canceled run", func(t *testing.T) {
		t.Parallel()
		var reads atomic.Int32
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				status := domain.RunStateRunning
				if reads.Add(1) > 1 {
					status = domain.RunStateCanceled
				}
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: status}, nil
			},
			UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				return store.ErrRunConflict
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-1", ""))

		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	})
}

func TestRunsCancelRacingAClaim(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-149 a cancel that loses to a claim cancels the run from its new state", func(t *testing.T) {
		t.Parallel()

		var mu sync.Mutex
		state := domain.RunStateQueued
		var movesFrom []domain.RunStateName
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				mu.Lock()
				defer mu.Unlock()
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: state}, nil
			},
			UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, from, to domain.RunStateName, _ map[string]any) error {
				mu.Lock()
				defer mu.Unlock()
				movesFrom = append(movesFrom, from)
				if from != state {
					return store.ErrRunConflict
				}
				if len(movesFrom) == 1 {
					// A worker claims the run between the read and the move.
					state = domain.RunStateRunning
					return store.ErrRunConflict
				}
				state = to
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-1", ""))

		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		var run domain.JobRun
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &run))
		assert.Equal(t, domain.RunStateCanceled, run.Status)
		assert.Equal(t, []domain.RunStateName{domain.RunStateQueued, domain.RunStateRunning}, movesFrom)
	})

	t.Run("RUNS-094 a cancel that keeps losing stops after a bounded number of tries", func(t *testing.T) {
		t.Parallel()

		var moves, reads atomic.Int32
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				// The run keeps changing state under the cancel.
				status := domain.RunStateRunning
				if reads.Add(1)%2 == 0 {
					status = domain.RunStateWaiting
				}
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: status}, nil
			},
			UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
				moves.Add(1)
				return store.ErrRunConflict
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-1", ""))

		require.Equal(t, http.StatusConflict, w.Code, "body: %s", w.Body.String())
		assert.Equal(t, int32(cancelMoveAttempts), moves.Load())
	})
}

func TestRunsCancelOfAnotherProjectsRun(t *testing.T) {
	t.Parallel()

	var moves atomic.Int32
	ms := &APIStoreMock{
		GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, ProjectID: "proj-bbb", Status: domain.RunStateQueued}, nil
		},
		UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
			moves.Add(1)
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
	_, err := srv.handleCancelRun(ctx, &CancelRunInput{RunID: "run-1"})

	require.Error(t, err)
	assert.True(t, isHumaStatusError(err, http.StatusNotFound), "RUNS-158 a run of another project is not found, got %v", err)
	assert.Zero(t, moves.Load(), "RUNS-158 the other project's run is not canceled")
}

// The store walks the whole tree in one call that starts at the canceled run. What it reaches is proven in
// cancel_descendants_integration_test.go.
func TestRunsCancelReachesEveryDescendant(t *testing.T) {
	t.Parallel()

	run := domain.JobRun{ID: "run-parent", ProjectID: "proj-1", Status: domain.RunStateRunning}
	var walks [][]string
	ms := &APIStoreMock{
		GetRunFunc: func(context.Context, string) (*domain.JobRun, error) { return new(run), nil },
		UpdateRunStatusScopedFunc: func(context.Context, store.TenantScope, string, domain.RunStateName, domain.RunStateName, map[string]any) error {
			run.Status = domain.RunStateCanceled
			return nil
		},
		CancelDescendantsOfRunsScopedFunc: func(_ context.Context, scope store.TenantScope, parentIDs []string, _ time.Time, _ string) (store.CanceledDescendants, error) {
			assert.Equal(t, "proj-1", scope.ProjectID(), "RUNS-233 the walk stays in the project of the run")
			assert.Equal(t, domain.RunStateCanceled, run.Status, "RUNS-233 the run is canceled first, so it starts no further child")
			walks = append(walks, parentIDs)
			return store.CanceledDescendants{Count: 2}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-parent", ""))
	require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
	assert.Equal(t, [][]string{{"run-parent"}}, walks, "RUNS-233 one walk from the canceled run")
}

func TestRunsCancelFailsWhenTheRunsBelowCannotBeCanceled(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct{ name, method, path, body string }{
		{"RUNS-476 one run", http.MethodDelete, "/v1/runs/run-parent", ""},
		{"RUNS-476 bulk", http.MethodPost, "/v1/runs/bulk-cancel", `{"run_ids":["run-parent"]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			run := &domain.JobRun{ID: "run-parent", ProjectID: "proj-1", Status: domain.RunStateRunning}
			ms := &APIStoreMock{
				GetRunFunc: func(context.Context, string) (*domain.JobRun, error) { return run, nil },
				GetRunsByIDsFunc: func(context.Context, []string) (map[string]*domain.JobRun, error) {
					return map[string]*domain.JobRun{run.ID: run}, nil
				},
				BulkCancelRunsScopedFunc: func(context.Context, store.TenantScope, []string, time.Time, string) ([]store.BulkCancelResult, error) {
					return []store.BulkCancelResult{{ID: run.ID, Canceled: true}}, nil
				},
				CancelDescendantsOfRunsScopedFunc: func(context.Context, store.TenantScope, []string, time.Time, string) (store.CanceledDescendants, error) {
					return store.CanceledDescendants{}, errors.New("connection lost")
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(tc.method, tc.path, tc.body))
			assert.Equal(t, http.StatusInternalServerError, w.Code, "the caller is told, so it can send the cancel again: %s", w.Body.String())
		})
	}
}

func TestRunsBulkCancelRepeatChangesNothing(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	runs := map[string]*domain.JobRun{
		"run-a": {ID: "run-a", ProjectID: "proj-1", Status: domain.RunStateQueued},
		"run-b": {ID: "run-b", ProjectID: "proj-1", Status: domain.RunStateRunning},
	}
	var bulkCalls atomic.Int32
	ms := &APIStoreMock{
		GetRunsByIDsFunc: func(_ context.Context, ids []string) (map[string]*domain.JobRun, error) {
			mu.Lock()
			defer mu.Unlock()
			out := make(map[string]*domain.JobRun, len(ids))
			for _, id := range ids {
				if run, ok := runs[id]; ok {
					copied := *run
					out[id] = &copied
				}
			}
			return out, nil
		},
		BulkCancelRunsScopedFunc: func(_ context.Context, _ store.TenantScope, ids []string, _ time.Time, _ string) ([]store.BulkCancelResult, error) {
			bulkCalls.Add(1)
			mu.Lock()
			defer mu.Unlock()
			results := make([]store.BulkCancelResult, 0, len(ids))
			for _, id := range ids {
				previous := runs[id].Status
				runs[id].Status = domain.RunStateCanceled
				results = append(results, store.BulkCancelResult{ID: id, PreviousStatus: previous, Canceled: true})
			}
			return results, nil
		},
		CancelDescendantsOfRunsScopedFunc: func(context.Context, store.TenantScope, []string, time.Time, string) (store.CanceledDescendants, error) {
			return store.CanceledDescendants{}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	call := func() BulkCancelResponse {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/bulk-cancel", `{"run_ids":["run-a","run-b"]}`))
		require.Equal(t, http.StatusOK, w.Code, "body: %s", w.Body.String())
		var resp BulkCancelResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		return resp
	}

	first := call()
	assert.Equal(t, 2, first.Canceled)
	assert.Equal(t, int32(1), bulkCalls.Load())

	second := call()
	assert.Zero(t, second.Canceled, "RUNS-246 the repeat cancels nothing")
	assert.Equal(t, 2, second.Skipped, "RUNS-246 the repeat reports each run as skipped")
	assert.Zero(t, second.Failed)
	assert.Equal(t, int32(1), bulkCalls.Load(), "RUNS-246 the repeat makes no store move")
	for _, result := range second.Results {
		assert.Equal(t, "skipped", result.Status)
		assert.Equal(t, "run is already canceled", result.Error)
	}
}

func TestRunsReplayCopiesPriorityTagsAndConcurrencyKey(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-179 RUNS-180 a replay copies priority, tags and the concurrency key", func(t *testing.T) {
		t.Parallel()

		original := &domain.JobRun{
			ID:             "run-orig",
			JobID:          "job-1",
			ProjectID:      "proj-1",
			Status:         domain.RunStateFailed,
			Payload:        json.RawMessage(`{"a":1}`),
			Priority:       7,
			Tags:           map[string]string{"team": "billing"},
			ConcurrencyKey: "tenant-9",
			IdempotencyKey: "idem-orig",
			JobVersion:     3,
		}
		var enqueued []*domain.JobRun
		ms := &APIStoreMock{
			GetRunFunc: func(context.Context, string) (*domain.JobRun, error) {
				copied := *original
				return &copied, nil
			},
			GetJobFunc: func(context.Context, string) (*domain.Job, error) {
				return &domain.Job{ID: "job-1", ProjectID: "proj-1", Enabled: true, TimeoutSecs: 60, Version: 3}, nil
			},
		}
		mq := &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
			enqueued = append(enqueued, run)
			return nil
		}}
		srv := newTestServer(t, ms, mq, nil)

		for range 2 {
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v1/runs/run-orig/replay", ""))
			require.Equal(t, http.StatusCreated, w.Code, "body: %s", w.Body.String())
		}

		require.Len(t, enqueued, 2, "RUNS-179 two replays make two runs")
		assert.NotSame(t, enqueued[0], enqueued[1])
		for _, replay := range enqueued {
			assert.NotEqual(t, "run-orig", replay.ID, "RUNS-179 the replay is its own run")
			assert.Equal(t, 7, replay.Priority, "RUNS-180")
			assert.Equal(t, map[string]string{"team": "billing"}, replay.Tags, "RUNS-180")
			assert.Equal(t, "tenant-9", replay.ConcurrencyKey, "RUNS-180")
			assert.Empty(t, replay.IdempotencyKey, "RUNS-180 the idempotency key is not copied")
			assert.Equal(t, "job-1", replay.JobID)
			assert.Equal(t, "run-orig", replay.ReplayOfRunID, "RUNS-179 the link is correct")
			assert.Equal(t, domain.TriggerReplay, replay.TriggeredBy, "RUNS-180")
			assert.JSONEq(t, `{"a":1}`, string(replay.Payload))
		}
		assert.Equal(t, domain.RunStateFailed, original.Status, "RUNS-179 the original is unchanged")
	})
}

func TestRunsErrorChainStaysOutOfResponses(t *testing.T) {
	t.Parallel()

	const marker = "pg-host-10.0.0.7-secret-chain-marker"
	chain := errors.New(marker)
	for range 1000 {
		chain = fmt.Errorf("layer: %w", chain)
	}
	ms := &APIStoreMock{
		GetRunFunc: func(context.Context, string) (*domain.JobRun, error) { return nil, chain },
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-1", ""))

	assert.Equal(t, http.StatusInternalServerError, w.Code)
	assert.NotContains(t, w.Body.String(), marker, "DOM-089 the cause chain is not serialized to the client")
	assert.NotContains(t, w.Body.String(), "layer:")
}

func TestRunsCancelReason(t *testing.T) {
	t.Parallel()

	longest := strings.Repeat("é", maxCancelReasonLen)
	for _, tc := range []struct {
		name   string
		body   string
		status int
		stored string
	}{
		{"no body stores the default text", "", http.StatusOK, "canceled by user"},
		{"an empty object stores the default text", `{}`, http.StatusOK, "canceled by user"},
		{"a blank reason stores the default text", `{"reason":"  "}`, http.StatusOK, "canceled by user"},
		{"a reason is stored", `{"reason":"duplicate order"}`, http.StatusOK, "duplicate order"},
		{"a reason of the longest length is stored", `{"reason":"` + longest + `"}`, http.StatusOK, longest},
		{"a longer reason is refused", `{"reason":"` + longest + `x"}`, http.StatusBadRequest, ""},
		{"a reason that is not text is refused", `{"reason":7}`, http.StatusBadRequest, ""},
	} {
		t.Run("RUNS-158 "+tc.name, func(t *testing.T) {
			t.Parallel()
			var mu sync.Mutex
			var stored []any
			ms := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.RunStateQueued}, nil
				},
				UpdateRunStatusScopedFunc: func(_ context.Context, _ store.TenantScope, _ string, _, _ domain.RunStateName, fields map[string]any) error {
					mu.Lock()
					defer mu.Unlock()
					stored = append(stored, fields["error"])
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, nil)

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v1/runs/run-1", tc.body))

			require.Equal(t, tc.status, w.Code, "body: %s", w.Body.String())
			mu.Lock()
			defer mu.Unlock()
			if tc.status != http.StatusOK {
				assert.Empty(t, stored, "a refused cancel moves nothing")
				return
			}
			assert.Equal(t, []any{tc.stored}, stored)
		})
	}
}
