//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package worker

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	straitcrypto "strait/internal/crypto"
	"strait/internal/dispatch"
	"strait/internal/domain"
	orcstore "strait/internal/store"
)

func TestExecutor_AdaptiveTimeout_UsesP95WhenHigherThanStatic(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(1500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 1), nil
	}
	store.getJobHealthStatsFn = func(context.Context, string, time.Time) (*orcstore.JobHealthStats, error) {
		return &orcstore.JobHealthStats{P95DurationSecs: 2.0}, nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
	exec.adaptiveTimeoutEnabled = true
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
	require.NotEqual(t, domain.
		RunStateTimedOut,
		calls[0].to)
}

func TestExecutor_AdaptiveTimeout_FallsBackToStaticWhenP95Lower(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(1 * time.Second)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 3), nil
	}
	store.getJobHealthStatsFn = func(context.Context, string, time.Time) (*orcstore.JobHealthStats, error) {
		return &orcstore.JobHealthStats{P95DurationSecs: 0.5}, nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
	exec.adaptiveTimeoutEnabled = true
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
}

func TestExecutor_AdaptiveTimeout_FallsBackOnError(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		time.Sleep(500 * time.Millisecond)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 2), nil
	}
	store.getJobHealthStatsFn = func(context.Context, string, time.Time) (*orcstore.JobHealthStats, error) {
		return nil, errors.New("health stats unavailable")
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
	exec.adaptiveTimeoutEnabled = true
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls,
		1)
	require.Equal(t,
		domain.RunStateCompleted,

		calls[0].to)
}

func TestExecutor_AdaptiveTimeout_DisabledDoesNotLoadHealthStats(t *testing.T) {
	t.Parallel()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()

	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) {
		return testJob(server.URL, 1, 1), nil
	}
	store.getJobHealthStatsFn = func(context.Context, string, time.Time) (*orcstore.JobHealthStats, error) {
		require.Fail(t, "adaptive timeout stats should not load when disabled")
		return nil, nil
	}

	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
	run := testRun(1)

	exec.execute(context.Background(), run)

	calls := store.statusUpdates()
	require.Len(t, calls, 1)
	require.Equal(t, domain.RunStateCompleted, calls[0].to)
}

// TestExecutor_AdaptiveTimeout_RunTokenLastsAsLongAsTheAttempt pins that an attempt stretched
// past the job's timeout is handed a token that lasts as long, on the call and on its fallback.
func TestExecutor_AdaptiveTimeout_RunTokenLastsAsLongAsTheAttempt(t *testing.T) {
	t.Parallel()

	const jobTimeoutSecs = 30

	for name, tc := range map[string]struct {
		p95Secs      float64
		runTimeoutIn time.Duration
		fallback     bool
		want         time.Duration
	}{
		"RUNS-133 a stretched attempt":                  {p95Secs: 100, want: 210 * time.Second},
		"RUNS-133 the fallback of a stretched attempt":  {p95Secs: 100, fallback: true, want: 210 * time.Second},
		"RUNS-133 a low p95 keeps the job's timeout":    {p95Secs: 5, want: 90 * time.Second},
		"RUNS-133 a run timeout still bounds the token": {p95Secs: 100, runTimeoutIn: 45 * time.Second, want: 105 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var token string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.fallback && r.URL.Path != "/fallback" {
					// A 429 is an answer the fallback endpoint is tried after.
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				token = r.Header.Get(dispatch.HeaderRunToken)
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(server.Close)
			job := testJob(server.URL, 1, jobTimeoutSecs)
			if tc.fallback {
				job.FallbackEndpointURL = server.URL + "/fallback"
			}
			store := &mockExecutorStore{
				getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil },
				getJobHealthStatsFn: func(context.Context, string, time.Time) (*orcstore.JobHealthStats, error) {
					return &orcstore.JobHealthStats{P95DurationSecs: tc.p95Secs}, nil
				},
			}
			exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
			exec.adaptiveTimeoutEnabled = true
			run := testRun(1)
			if tc.runTimeoutIn > 0 {
				run.DeadlineAt = new(time.Now().Add(tc.runTimeoutIn))
			}

			exec.execute(context.Background(), run)

			claims, err := straitcrypto.ParseRunToken(testRunTokenKey, token, time.Now)
			require.NoError(t, err)
			assert.WithinDuration(t, time.Now().Add(tc.want), claims.ExpiresAt.Time, 2*time.Second)
		})
	}
}
