package rest

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// trigEventStore wires a mutable event source and subscription list behind the
// store mock, the way the event_sources and event_subscriptions tables behave
// between two dispatch calls.
type trigEventStore struct {
	mu       sync.Mutex
	source   *domain.EventSource
	sourceEr error
	subs     []domain.EventSubscription
	subsErr  error
	jobs     map[string]*domain.Job
	listHits atomic.Int32
}

func (e *trigEventStore) mock() *APIStoreMock {
	return &APIStoreMock{
		AreJobDependenciesSatisfiedFunc: dependenciesMet,
		GetEventSourceByNameFunc: func(_ context.Context, projectID, name string) (*domain.EventSource, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.sourceEr != nil {
				return nil, e.sourceEr
			}
			src := *e.source
			src.ProjectID = projectID
			src.Name = name
			return &src, nil
		},
		ListEventSubscriptionsBySourceFunc: func(_ context.Context, _ store.TenantScope, _ string) ([]domain.EventSubscription, error) {
			e.listHits.Add(1)
			e.mu.Lock()
			defer e.mu.Unlock()
			if e.subsErr != nil {
				return nil, e.subsErr
			}
			return append([]domain.EventSubscription(nil), e.subs...), nil
		},
		GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
			e.mu.Lock()
			defer e.mu.Unlock()
			job, ok := e.jobs[id]
			if !ok {
				return nil, store.ErrJobNotFound
			}
			copied := *job
			return &copied, nil
		},
	}
}

func (e *trigEventStore) setSubs(subs ...domain.EventSubscription) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.subs = subs
}

func trigJobSub(id, jobID string, enabled bool, filter string) domain.EventSubscription {
	sub := domain.EventSubscription{ID: id, SourceID: "src-1", TargetType: "job", TargetID: jobID, Enabled: enabled}
	if filter != "" {
		sub.FilterExpr = json.RawMessage(filter)
	}
	return sub
}

func newTrigEventStore(jobIDs ...string) *trigEventStore {
	jobs := make(map[string]*domain.Job, len(jobIDs))
	for _, id := range jobIDs {
		jobs[id] = &domain.Job{ID: id, ProjectID: "proj-1", Enabled: true, Version: 1, VersionID: "jv-1"}
	}
	return &trigEventStore{source: &domain.EventSource{ID: "src-1", Enabled: true}, jobs: jobs}
}

type trigRunRecorder struct {
	mu   sync.Mutex
	runs []domain.JobRun
	fail func(run *domain.JobRun) error
}

func (r *trigRunRecorder) queue() *mockQueue {
	return &mockQueue{enqueueFn: func(_ context.Context, run *domain.JobRun) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		if r.fail != nil {
			if err := r.fail(run); err != nil {
				return err
			}
		}
		run.ID = fmt.Sprintf("run-%d", len(r.runs)+1)
		r.runs = append(r.runs, *run)
		return nil
	}}
}

func (r *trigRunRecorder) jobIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]string, 0, len(r.runs))
	for i := range r.runs {
		run := &r.runs[i]
		out = append(out, run.JobID)
	}
	return out
}

func trigDispatch(t *testing.T, srv *Server, payload string, headers map[string]string) *httptest.ResponseRecorder {
	t.Helper()
	body := `{"source":"my-source","project_id":"proj-1","payload":` + payload + `}`
	req := authedRequest(http.MethodPost, "/v2/events", body)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return w
}

func trigDispatched(t *testing.T, w *httptest.ResponseRecorder) int {
	t.Helper()
	var resp map[string]any
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
	return int(mustBe[float64](t, resp["dispatched"]))
}

func TestTRIG061_StripeTimestampWindowAtTheAPI(t *testing.T) {
	t.Parallel()

	const secret = "whsec_dispatch"
	const payload = `{"type":"deploy"}`
	sign := func(ts int64) string {
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(strconv.FormatInt(ts, 10)))
		mac.Write([]byte("."))
		mac.Write([]byte(payload))
		return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
	}

	newServer := func(t *testing.T) (*Server, *trigEventStore, *trigRunRecorder) {
		t.Helper()
		es := newTrigEventStore("job-1")
		es.source = &domain.EventSource{
			ID: "src-1", Enabled: true,
			SignatureHeader: "Stripe-Signature", SignatureAlgorithm: "stripe-v1",
			SignatureSecretEnc: []byte("encrypted:" + secret),
		}
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
		ms := es.mock()
		ms.TryAcquireIdempotencyKeyFunc = func(_ context.Context, _ store.ProjectScope, _ string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			return store.IdempotencyAcquired, 0, nil, nil, nil
		}
		rec := &trigRunRecorder{}
		return newTestServerWithEncryptor(t, ms, rec.queue(), &mockEncryptor{}), es, rec
	}

	for _, tc := range []struct {
		name string
		skew time.Duration
		want int
	}{
		{name: "TRIG-061 a timestamp 290 seconds old is accepted", skew: -290 * time.Second, want: http.StatusCreated},
		{name: "TRIG-061 a timestamp 290 seconds ahead is accepted", skew: 290 * time.Second, want: http.StatusCreated},
		{name: "TRIG-061 a timestamp 330 seconds old is rejected", skew: -330 * time.Second, want: http.StatusUnauthorized},
		{name: "TRIG-061 a timestamp 330 seconds ahead is rejected", skew: 330 * time.Second, want: http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			srv, es, rec := newServer(t)
			w := trigDispatch(t, srv, payload, map[string]string{"Stripe-Signature": sign(time.Now().Add(tc.skew).Unix())})
			require.Equal(t, tc.want, w.Code)
			if tc.want == http.StatusCreated {
				assert.Equal(t, 1, trigDispatched(t, w))
				assert.Len(t, rec.jobIDs(), 1)
				return
			}
			assert.Zero(t, es.listHits.Load(), "a rejected signature never reaches the subscriptions")
			assert.Empty(t, rec.jobIDs())
		})
	}
}

func TestTRIG064_DisabledOrDeletedSourceDispatchesNothing(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-064 a disabled source is rejected and nothing is dispatched", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1")
		es.source.Enabled = false
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusBadRequest, w.Code)
		assert.Zero(t, es.listHits.Load())
		assert.Empty(t, rec.jobIDs())
	})

	t.Run("TRIG-064 a deleted source is not found and nothing is dispatched", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1")
		es.sourceEr = store.ErrEventSourceNotFound
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusNotFound, w.Code)
		assert.Zero(t, es.listHits.Load())
		assert.Empty(t, rec.jobIDs())
	})

	t.Run("TRIG-064 disabling the source takes effect on the next event", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1")
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		require.Equal(t, http.StatusCreated, trigDispatch(t, srv, `{"n":1}`, nil).Code)
		es.mu.Lock()
		es.source.Enabled = false
		es.mu.Unlock()
		require.Equal(t, http.StatusBadRequest, trigDispatch(t, srv, `{"n":2}`, nil).Code)

		assert.Len(t, rec.jobIDs(), 1)
	})
}

func TestTRIG068_EventsDuringAnOutageAreRetryable(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-068 a store outage on the source lookup answers a retryable status, not 404", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1")
		es.sourceEr = errors.New("connection refused")
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		assert.Empty(t, rec.jobIDs())
	})

	t.Run("TRIG-068 an enqueue failure answers a retryable status and the retry starts the run", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1")
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
		var attempts atomic.Int32
		rec := &trigRunRecorder{fail: func(*domain.JobRun) error {
			if attempts.Add(1) == 1 {
				return errors.New("queue unavailable")
			}
			return nil
		}}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)
		key := map[string]string{"Idempotency-Key": "delivery-68"}

		first := trigDispatch(t, srv, `{"type":"deploy"}`, key)
		require.Equal(t, http.StatusServiceUnavailable, first.Code)
		assert.Empty(t, rec.jobIDs(), "nothing is accepted while the write failed")

		second := trigDispatch(t, srv, `{"type":"deploy"}`, key)
		require.Equal(t, http.StatusCreated, second.Code)
		assert.Equal(t, 1, trigDispatched(t, second))
		assert.Equal(t, []string{"job-1"}, rec.jobIDs())
	})

	t.Run("TRIG-068 a signed event whose dispatch failed releases its replay claim for the retry", func(t *testing.T) {
		t.Parallel()
		const secret = "replay-secret"
		const payload = `{"data":"test"}`
		mac := hmac.New(sha256.New, []byte(secret))
		mac.Write([]byte(payload))
		sig := "sha256=" + hex.EncodeToString(mac.Sum(nil))

		es := newTrigEventStore("job-1")
		es.source = &domain.EventSource{
			ID: "src-1", Enabled: true,
			SignatureHeader: "X-Sig", SignatureAlgorithm: "hmac-sha256",
			SignatureSecretEnc: []byte("encrypted:" + secret),
		}
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))

		var mu sync.Mutex
		claimed := map[string]bool{}
		ms := es.mock()
		ms.TryAcquireIdempotencyKeyFunc = func(_ context.Context, _ store.ProjectScope, key string, _ string, _ time.Duration) (string, int, http.Header, []byte, error) {
			mu.Lock()
			defer mu.Unlock()
			if claimed[key] {
				return "exists", 0, nil, nil, nil
			}
			claimed[key] = true
			return store.IdempotencyAcquired, 0, nil, nil, nil
		}
		ms.DeleteIdempotencyKeyFunc = func(_ context.Context, _ store.ProjectScope, key string) (int64, error) {
			mu.Lock()
			defer mu.Unlock()
			delete(claimed, key)
			return 1, nil
		}
		var attempts atomic.Int32
		rec := &trigRunRecorder{fail: func(*domain.JobRun) error {
			if attempts.Add(1) == 1 {
				return errors.New("queue unavailable")
			}
			return nil
		}}
		srv := newTestServerWithEncryptor(t, ms, rec.queue(), &mockEncryptor{})

		require.Equal(t, http.StatusServiceUnavailable, trigDispatch(t, srv, payload, map[string]string{"X-Sig": sig}).Code)
		retry := trigDispatch(t, srv, payload, map[string]string{"X-Sig": sig})
		require.Equal(t, http.StatusCreated, retry.Code, "the retry must not be rejected as a replay")
		assert.Equal(t, 1, trigDispatched(t, retry))
	})

	t.Run("TRIG-068 an accepted event has its run written before the response", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1", "job-2")
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""), trigJobSub("sub-2", "job-2", true, ""))
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusCreated, w.Code)
		assert.Len(t, rec.jobIDs(), trigDispatched(t, w), "dispatched counts only written runs")
	})

	t.Run("TRIG-068 an admission limit is a final answer, not a retry", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-1")
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
		rec := &trigRunRecorder{fail: func(*domain.JobRun) error { return errTriggerJobRateLimitExceeded }}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusCreated, w.Code)
		assert.Zero(t, trigDispatched(t, w))
	})

	t.Run("TRIG-068 a target job deleted after the subscription was made is skipped, not retried", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore()
		es.setSubs(trigJobSub("sub-1", "job-gone", true, ""))
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusCreated, w.Code)
		assert.Zero(t, trigDispatched(t, w))
	})
}

//nolint:tparallel // each step changes the subscriptions the next one reads.
func TestTRIG078_SubscriptionToggleTakesEffectOnTheNextEvent(t *testing.T) {
	t.Parallel()

	es := newTrigEventStore("job-1")
	rec := &trigRunRecorder{}
	srv := newTestServer(t, es.mock(), rec.queue(), nil)

	send := func(n int) int {
		w := trigDispatch(t, srv, fmt.Sprintf(`{"type":"deploy","n":%d}`, n), nil)
		require.Equal(t, http.StatusCreated, w.Code)
		return trigDispatched(t, w)
	}

	//nolint:paralleltest // each step changes the subscriptions the next one reads.
	t.Run("TRIG-078 an enabled subscription starts a run", func(t *testing.T) {
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
		assert.Equal(t, 1, send(1))
	})

	//nolint:paralleltest // each step changes the subscriptions the next one reads.
	t.Run("TRIG-078 a disabled subscription does not fire", func(t *testing.T) {
		es.setSubs(trigJobSub("sub-1", "job-1", false, ""))
		assert.Zero(t, send(2))
	})

	//nolint:paralleltest // each step changes the subscriptions the next one reads.
	t.Run("TRIG-078 re-enabling it fires again", func(t *testing.T) {
		es.setSubs(trigJobSub("sub-1", "job-1", true, ""))
		assert.Equal(t, 1, send(3))
	})

	//nolint:paralleltest // each step changes the subscriptions the next one reads.
	t.Run("TRIG-078 a deleted subscription does not fire", func(t *testing.T) {
		es.setSubs()
		assert.Zero(t, send(4))
	})

	//nolint:paralleltest // each step changes the subscriptions the next one reads.
	t.Run("TRIG-078 only the enabled subscription fires when one of two is disabled", func(t *testing.T) {
		es.mu.Lock()
		es.jobs["job-2"] = &domain.Job{ID: "job-2", ProjectID: "proj-1", Enabled: true, Version: 1, VersionID: "jv-1"}
		es.mu.Unlock()
		es.setSubs(trigJobSub("sub-1", "job-1", false, ""), trigJobSub("sub-2", "job-2", true, ""))
		before := len(rec.jobIDs())
		assert.Equal(t, 1, send(5))
		ids := rec.jobIDs()
		assert.Equal(t, "job-2", ids[len(ids)-1])
		assert.Len(t, ids, before+1)
	})
}

func TestTRIG084_OneEventManySubscriptions(t *testing.T) {
	t.Parallel()

	t.Run("TRIG-084 each match starts one run and each non-match starts none", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-a", "job-b", "job-c", "job-d", "job-e")
		es.setSubs(
			trigJobSub("sub-a", "job-a", true, `{"eq":[["type","deploy"]]}`),
			trigJobSub("sub-b", "job-b", true, `{"has":["env"]}`),
			trigJobSub("sub-c", "job-c", true, ""),
			trigJobSub("sub-d", "job-d", true, `{"eq":[["type","build"]]}`),
			trigJobSub("sub-e", "job-e", false, ""),
		)
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy","env":"prod"}`, nil)

		require.Equal(t, http.StatusCreated, w.Code)
		assert.Equal(t, 3, trigDispatched(t, w))
		assert.ElementsMatch(t, []string{"job-a", "job-b", "job-c"}, rec.jobIDs())
		for _, run := range rec.runs {
			assert.Equal(t, "event", run.TriggeredBy)
			assert.JSONEq(t, `{"type":"deploy","env":"prod"}`, string(run.Payload))
			assert.Equal(t, "proj-1", run.ProjectID)
		}
	})

	t.Run("TRIG-084 a large fan-out starts exactly the matching runs", func(t *testing.T) {
		t.Parallel()
		const total = 200
		ids := make([]string, 0, total)
		subs := make([]domain.EventSubscription, 0, total)
		wantMatches := 0
		for i := range total {
			id := fmt.Sprintf("job-%03d", i)
			ids = append(ids, id)
			filter := `{"eq":[["type","deploy"]]}`
			if i%4 == 0 {
				filter = `{"eq":[["type","other"]]}`
			} else {
				wantMatches++
			}
			subs = append(subs, trigJobSub(fmt.Sprintf("sub-%03d", i), id, true, filter))
		}
		es := newTrigEventStore(ids...)
		es.setSubs(subs...)
		rec := &trigRunRecorder{}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusCreated, w.Code)
		assert.Equal(t, wantMatches, trigDispatched(t, w))
		assert.Len(t, rec.jobIDs(), wantMatches)
	})

	t.Run("TRIG-084 one failing subscription does not stop the others from starting", func(t *testing.T) {
		t.Parallel()
		es := newTrigEventStore("job-a", "job-b", "job-c")
		es.setSubs(trigJobSub("sub-a", "job-a", true, ""), trigJobSub("sub-b", "job-b", true, ""), trigJobSub("sub-c", "job-c", true, ""))
		rec := &trigRunRecorder{fail: func(run *domain.JobRun) error {
			if run.JobID == "job-b" {
				return errors.New("queue unavailable")
			}
			return nil
		}}
		srv := newTestServer(t, es.mock(), rec.queue(), nil)

		w := trigDispatch(t, srv, `{"type":"deploy"}`, nil)

		require.Equal(t, http.StatusCreated, w.Code)
		assert.Equal(t, 2, trigDispatched(t, w))
		assert.ElementsMatch(t, []string{"job-a", "job-c"}, rec.jobIDs())
	})
}

func TestTRIG015_ScheduleReadsStayInTheOwnerTenant(t *testing.T) {
	t.Parallel()

	foreign := func(projectID, envID string) *APIStoreMock {
		return &APIStoreMock{
			GetJobFunc: func(_ context.Context, id string) (*domain.Job, error) {
				return &domain.Job{ID: id, ProjectID: projectID, EnvironmentID: envID, Cron: "* * * * *", Enabled: true}, nil
			},
			UpdateJobFunc: func(context.Context, store.TenantScope, *domain.Job) error {
				require.Fail(t, "UpdateJob must not run for a foreign schedule")
				return nil
			},
			PauseJobFunc: func(context.Context, store.TenantScope, string, string) error {
				require.Fail(t, "PauseJob must not run for a foreign schedule")
				return nil
			},
			ResumeJobFunc: func(context.Context, store.TenantScope, string) error {
				require.Fail(t, "ResumeJob must not run for a foreign schedule")
				return nil
			},
			DeleteJobFunc: func(context.Context, store.TenantScope, string) error {
				require.Fail(t, "DeleteJob must not run for a foreign schedule")
				return nil
			},
		}
	}

	type probe struct {
		name string
		call func(srv *Server, ctx context.Context) error
	}
	probes := []probe{
		{name: "read", call: func(srv *Server, ctx context.Context) error {
			_, err := srv.handleGetJob(ctx, &GetJobInput{JobID: "job-foreign"})
			return err
		}},
		{name: "update", call: func(srv *Server, ctx context.Context) error {
			name := "renamed"
			_, err := srv.handleUpdateJob(ctx, &UpdateJobInput{JobID: "job-foreign", Body: UpdateJobRequest{Name: &name}})
			return err
		}},
		{name: "pause", call: func(srv *Server, ctx context.Context) error {
			_, err := srv.handlePauseJob(ctx, &PauseJobInput{JobID: "job-foreign"})
			return err
		}},
		{name: "resume", call: func(srv *Server, ctx context.Context) error {
			_, err := srv.handleResumeJob(ctx, &ResumeJobInput{JobID: "job-foreign"})
			return err
		}},
		{name: "delete", call: func(srv *Server, ctx context.Context) error {
			_, err := srv.handleDeleteJob(ctx, &DeleteJobInput{JobID: "job-foreign"})
			return err
		}},
	}

	for _, p := range probes {
		t.Run("TRIG-015 "+p.name+" of a schedule in another project is not found", func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, foreign("proj-bbb", ""), &mockQueue{}, nil)
			ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
			assert.True(t, isHumaStatusError(p.call(srv, ctx), http.StatusNotFound))
		})
		t.Run("TRIG-015 "+p.name+" of a schedule in another environment is not found", func(t *testing.T) {
			t.Parallel()
			srv := newTestServer(t, foreign("proj-aaa", "env-staging"), &mockQueue{}, nil)
			ctx := context.WithValue(context.Background(), ctxProjectIDKey, "proj-aaa")
			ctx = context.WithValue(ctx, ctxEnvironmentIDKey, "env-prod")
			assert.True(t, isHumaStatusError(p.call(srv, ctx), http.StatusNotFound))
		})
	}

	t.Run("TRIG-015 a list for one project never returns another project's schedule", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			ListJobsFunc: func(_ context.Context, scope store.TenantScope, _ int, _ *domain.PageCursor) ([]domain.Job, error) {
				projectID := scope.ProjectID()
				if projectID == "proj-aaa" {
					return []domain.Job{{ID: "job-a", ProjectID: "proj-aaa", Cron: "* * * * *"}}, nil
				}
				return []domain.Job{{ID: "job-b", ProjectID: "proj-bbb", Cron: "* * * * *"}}, nil
			},
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedProjectRequest(http.MethodGet, "/v2/jobs", "", "proj-aaa"))
		require.Equal(t, http.StatusOK, w.Code)
		assert.Contains(t, w.Body.String(), "job-a")
		assert.NotContains(t, w.Body.String(), "job-b")
	})
}
