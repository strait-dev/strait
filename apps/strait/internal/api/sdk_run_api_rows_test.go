package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// sdkRequestWithToken is sdkRequest with a caller-chosen bearer token.
func sdkRequestWithToken(t *testing.T, method, path, runID, token, body string) *http.Request {
	t.Helper()
	r := sdkRequest(t, method, path, runID, body)
	r.Header.Set("Authorization", "Bearer "+token)
	rctx := chi.NewRouteContext()
	rctx.URLParams.Add("runID", runID)
	return r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
}

func TestSDKRunTokenOnEveryCall(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name       string
		token      func(t *testing.T) string
		runStatus  domain.RunStatus
		runAttempt int
		wantStatus int
		wantRuns   bool
	}{
		{
			name:       "a valid token for the executing attempt is accepted",
			token:      func(t *testing.T) string { return generateRunToken(t, "run-1") },
			runStatus:  domain.StatusExecuting,
			runAttempt: 1,
			wantStatus: http.StatusOK,
			wantRuns:   true,
		},
		{
			name:       "an expired token is rejected",
			token:      func(t *testing.T) string { return generateExpiredRunToken(t, "run-1") },
			runStatus:  domain.StatusExecuting,
			runAttempt: 1,
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "a token issued for another run is rejected",
			token:      func(t *testing.T) string { return generateRunToken(t, "run-2") },
			runStatus:  domain.StatusExecuting,
			runAttempt: 1,
			wantStatus: http.StatusForbidden,
		},
		{
			name:       "a token for a terminal run is rejected",
			token:      func(t *testing.T) string { return generateRunToken(t, "run-1") },
			runStatus:  domain.StatusCompleted,
			runAttempt: 1,
			wantStatus: http.StatusGone,
		},
		{
			name:       "a token from a stale attempt is rejected",
			token:      func(t *testing.T) string { return generateRunToken(t, "run-1") },
			runStatus:  domain.StatusExecuting,
			runAttempt: 2,
			wantStatus: http.StatusUnauthorized,
		},
	}

	for _, tc := range cases {
		t.Run("SDK-085 "+tc.name, func(t *testing.T) {
			t.Parallel()
			var heartbeats atomic.Int32
			ms := &APIStoreMock{
				UpdateHeartbeatFunc: func(context.Context, string) error {
					heartbeats.Add(1)
					return nil
				},
			}
			ms.SetRunTokenStateFunc(func(context.Context, string) (domain.RunStatus, int, string, error) {
				return tc.runStatus, tc.runAttempt, "proj-1", nil
			})
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, sdkRequestWithToken(t, http.MethodPost, "/sdk/v1/runs/run-1/heartbeat", "run-1", tc.token(t), ""))

			assert.Equal(t, tc.wantStatus, rec.Code)
			if tc.wantRuns {
				assert.EqualValues(t, 1, heartbeats.Load())
				return
			}
			assert.Zero(t, heartbeats.Load(), "a rejected token must not reach the handler")
		})
	}
}

func TestSDKHeartbeatRenewsTheLease(t *testing.T) {
	t.Parallel()

	t.Run("SDK-087 a heartbeat renews the lease of the run", func(t *testing.T) {
		t.Parallel()
		var renewed []string
		ms := &APIStoreMock{
			UpdateHeartbeatFunc: func(_ context.Context, id string) error {
				renewed = append(renewed, id)
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		for range 3 {
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/heartbeat", "run-1", ""))
			require.Equal(t, http.StatusOK, rec.Code)
		}

		assert.Equal(t, []string{"run-1", "run-1", "run-1"}, renewed)
	})

	t.Run("SDK-087 a store error answers an error envelope and the next heartbeat still works", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		ms := &APIStoreMock{
			UpdateHeartbeatFunc: func(context.Context, string) error {
				if calls.Add(1) == 1 {
					return errors.New("connection reset")
				}
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		failed := httptest.NewRecorder()
		srv.ServeHTTP(failed, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/heartbeat", "run-1", ""))
		require.Equal(t, http.StatusInternalServerError, failed.Code)
		assert.Equal(t, ErrorCodeInternalError, decodeEnvelope(t, failed).Error.Code)
		assert.NotContains(t, failed.Body.String(), "connection reset", "the store error text stays out of the response")

		recovered := httptest.NewRecorder()
		srv.ServeHTTP(recovered, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/heartbeat", "run-1", ""))
		assert.Equal(t, http.StatusOK, recovered.Code)
	})
}

// statefulRunStore serves one run whose status follows the status transitions the handler asks
// for, so a second call sees what the first one wrote.
type statefulRunStore struct {
	*APIStoreMock
	mu          sync.Mutex
	status      domain.RunStatus
	transitions []domain.RunStatus
}

func newStatefulRunStore() *statefulRunStore {
	s := &statefulRunStore{APIStoreMock: &APIStoreMock{}, status: domain.StatusExecuting}
	s.GetRunFunc = func(_ context.Context, id string) (*domain.JobRun, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		return &domain.JobRun{ID: id, Status: s.status, ProjectID: "proj-1", Attempt: 1}, nil
	}
	s.UpdateRunStatusFunc = func(_ context.Context, _ string, from, to domain.RunStatus, _ map[string]any) error {
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.status != from {
			return store.ErrRunConflict
		}
		s.status = to
		s.transitions = append(s.transitions, to)
		return nil
	}
	s.SetRunTokenStateFunc(func(context.Context, string) (domain.RunStatus, int, string, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.status, 1, "proj-1", nil
	})
	return s
}

func TestSDKCompleteAndFail(t *testing.T) {
	t.Parallel()

	t.Run("SDK-088 complete records the result once and a repeat is refused", func(t *testing.T) {
		t.Parallel()
		ms := newStatefulRunStore()
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		first := httptest.NewRecorder()
		srv.ServeHTTP(first, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/complete", "run-1", `{"result":{"ok":true}}`))
		second := httptest.NewRecorder()
		srv.ServeHTTP(second, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/complete", "run-1", `{"result":{"ok":false}}`))

		require.Equal(t, http.StatusOK, first.Code)
		assert.Equal(t, http.StatusGone, second.Code, "the run is terminal, so its token no longer works")
		assert.Equal(t, []domain.RunStatus{domain.StatusCompleted}, ms.transitions, "one transition, written once")
	})

	t.Run("SDK-088 fail records the error once and a repeat is refused", func(t *testing.T) {
		t.Parallel()
		ms := newStatefulRunStore()
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		first := httptest.NewRecorder()
		srv.ServeHTTP(first, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/fail", "run-1", `{"error":"boom"}`))
		second := httptest.NewRecorder()
		srv.ServeHTTP(second, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/fail", "run-1", `{"error":"again"}`))

		require.Equal(t, http.StatusOK, first.Code)
		assert.Equal(t, http.StatusGone, second.Code)
		assert.Equal(t, []domain.RunStatus{domain.StatusFailed}, ms.transitions)
	})

	t.Run("SDK-088 a lost race for the final state is a 409 and a missing run is a 404", func(t *testing.T) {
		t.Parallel()
		for _, path := range []string{"complete", "fail"} {
			body := `{}`
			if path == "fail" {
				body = `{"error":"boom"}`
			}

			conflict := &APIStoreMock{
				GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
					return &domain.JobRun{ID: id, Status: domain.StatusExecuting}, nil
				},
				UpdateRunStatusFunc: func(context.Context, string, domain.RunStatus, domain.RunStatus, map[string]any) error {
					return store.ErrRunConflict
				},
			}
			rec := httptest.NewRecorder()
			newTestServer(t, conflict, &mockQueue{}, &mockPublisher{}).ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/"+path, "run-1", body))
			assert.Equal(t, http.StatusConflict, rec.Code, path)

			missing := &APIStoreMock{
				GetRunFunc: func(context.Context, string) (*domain.JobRun, error) { return nil, store.ErrRunNotFound },
			}
			rec = httptest.NewRecorder()
			newTestServer(t, missing, &mockQueue{}, &mockPublisher{}).ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/"+path, "run-1", body))
			assert.Equal(t, http.StatusNotFound, rec.Code, path)
		}
	})

	t.Run("SDK-088 a child finishing with every sibling terminal resumes the waiting parent", func(t *testing.T) {
		t.Parallel()
		var parentTransition [2]domain.RunStatus
		ms := newStatefulRunStore()
		inner := ms.GetRunFunc
		ms.GetRunFunc = func(ctx context.Context, id string) (*domain.JobRun, error) {
			if id == "run-parent" {
				return &domain.JobRun{ID: id, Status: domain.StatusWaiting, ProjectID: "proj-1"}, nil
			}
			run, err := inner(ctx, id)
			if run != nil {
				run.ParentRunID = "run-parent"
			}
			return run, err
		}
		innerUpdate := ms.UpdateRunStatusFunc
		ms.UpdateRunStatusFunc = func(ctx context.Context, id string, from, to domain.RunStatus, fields map[string]any) error {
			if id == "run-parent" {
				parentTransition = [2]domain.RunStatus{from, to}
				return nil
			}
			return innerUpdate(ctx, id, from, to, fields)
		}
		ms.AreAllDescendantsTerminalFunc = func(context.Context, string) (bool, error) { return true, nil }
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-child/complete", "run-child", `{}`))

		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, [2]domain.RunStatus{domain.StatusWaiting, domain.StatusQueued}, parentTransition)
	})
}

func TestSDKLogAndProgress(t *testing.T) {
	t.Parallel()

	t.Run("SDK-089 a log line is stored on the run with its level and data", func(t *testing.T) {
		t.Parallel()
		var got *domain.RunEvent
		ms := &APIStoreMock{
			InsertEventFunc: func(_ context.Context, event *domain.RunEvent) error {
				got = event
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/log", "run-1", `{"level":"warn","message":"slow upstream","data":{"ms":1200}}`))

		require.Equal(t, http.StatusCreated, rec.Code)
		require.NotNil(t, got)
		assert.Equal(t, "run-1", got.RunID)
		assert.Equal(t, "warn", got.Level)
		assert.Equal(t, "slow upstream", got.Message)
		assert.JSONEq(t, `{"ms":1200}`, string(got.Data))
	})

	for _, percent := range []int{0, 1, 50, 100} {
		t.Run("SDK-089 progress "+strconv.Itoa(percent)+" percent is stored", func(t *testing.T) {
			t.Parallel()
			var got *domain.RunEvent
			ms := &APIStoreMock{
				InsertEventFunc: func(_ context.Context, event *domain.RunEvent) error {
					got = event
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/progress", "run-1", `{"percent":`+strconv.Itoa(percent)+`,"message":"working"}`))

			require.Equal(t, http.StatusCreated, rec.Code)
			require.NotNil(t, got)
			assert.Equal(t, domain.EventProgress, got.Type)
			var data map[string]any
			require.NoError(t, json.Unmarshal(got.Data, &data))
			assert.EqualValues(t, percent, data["percent"])
		})
	}

	for _, percent := range []string{"-1", "101", "1000", `"half"`} {
		t.Run("SDK-089 progress "+percent+" is rejected and nothing is stored", func(t *testing.T) {
			t.Parallel()
			ms := &APIStoreMock{
				InsertEventFunc: func(context.Context, *domain.RunEvent) error {
					require.Fail(t, "an invalid percent must not be stored")
					return nil
				},
			}
			srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/progress", "run-1", `{"percent":`+percent+`}`))

			assert.GreaterOrEqual(t, rec.Code, 400)
			assert.Less(t, rec.Code, 500)
		})
	}
}

func TestSDKWaitForEvent(t *testing.T) {
	t.Parallel()

	waitRequest := func(t *testing.T, body string) *http.Request {
		t.Helper()
		return sdkRequest(t, http.MethodPost, "/sdk/v1/runs/run-1/wait-for-event", "run-1", body)
	}

	t.Run("SDK-093 a wait parks the run and registers an event trigger for it", func(t *testing.T) {
		t.Parallel()
		var created *domain.EventTrigger
		var from, to domain.RunStatus
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.StatusExecuting}, nil
			},
			UpdateRunStatusFunc: func(_ context.Context, _ string, f, tt domain.RunStatus, _ map[string]any) error {
				from, to = f, tt
				return nil
			},
			CreateEventTriggerFunc: func(_ context.Context, trigger *domain.EventTrigger) error {
				created = trigger
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, waitRequest(t, `{"event_key":"order:42","timeout_secs":600}`))

		require.Equal(t, http.StatusOK, rec.Code)
		assert.Equal(t, domain.StatusExecuting, from)
		assert.Equal(t, domain.StatusWaiting, to)
		require.NotNil(t, created)
		assert.Equal(t, "order:42", created.EventKey)
		assert.Equal(t, "run-1", created.JobRunID)
		assert.Equal(t, 600, created.TimeoutSecs)
	})

	t.Run("SDK-093 a timeout above the maximum is rejected before anything is written", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			CreateEventTriggerFunc: func(context.Context, *domain.EventTrigger) error {
				require.Fail(t, "an over-limit timeout must not create a trigger")
				return nil
			},
			UpdateRunStatusFunc: func(context.Context, string, domain.RunStatus, domain.RunStatus, map[string]any) error {
				require.Fail(t, "an over-limit timeout must not park the run")
				return nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, waitRequest(t, `{"event_key":"order:42","timeout_secs":2592001}`))

		assert.Equal(t, http.StatusBadRequest, rec.Code)
		assert.Equal(t, ErrorCodeBadRequest, decodeEnvelope(t, rec).Error.Code)
	})

	t.Run("SDK-093 a timeout exactly at the maximum is accepted", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
				return &domain.JobRun{ID: id, ProjectID: "proj-1", Status: domain.StatusExecuting}, nil
			},
			UpdateRunStatusFunc: func(context.Context, string, domain.RunStatus, domain.RunStatus, map[string]any) error {
				return nil
			},
			CreateEventTriggerFunc: func(context.Context, *domain.EventTrigger) error { return nil },
		}
		srv := newTestServer(t, ms, &mockQueue{}, &mockPublisher{})

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, waitRequest(t, `{"event_key":"order:42","timeout_secs":2592000}`))

		assert.Equal(t, http.StatusOK, rec.Code)
	})
}
