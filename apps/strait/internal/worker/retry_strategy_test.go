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

	"strait/internal/domain"
)

// scheduledRetryDelay runs one failing dispatch of a job and returns how long
// after the dispatch the retry was scheduled to become due.
func scheduledRetryDelay(t *testing.T, job *domain.Job, attempt int) time.Duration {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	t.Cleanup(server.Close)

	job.EndpointURL = server.URL
	store := &mockExecutorStore{}
	store.getJobFn = func(context.Context, string) (*domain.Job, error) { return job, nil }
	exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())

	before := time.Now()
	exec.execute(context.Background(), testRun(attempt))

	retries := store.scheduleRetries()
	require.Len(t, retries, 1)
	assert.Equal(t, attempt+1, retries[0].attempt)
	return retries[0].at.Sub(before)
}

func TestJobRunRetryUsesConfiguredStrategy(t *testing.T) {
	t.Parallel()

	const jitter = 0.2
	within := func(t *testing.T, got time.Duration, want time.Duration) {
		t.Helper()
		slack := 250 * time.Millisecond
		low := time.Duration(float64(want)*(1-jitter)) - slack
		high := time.Duration(float64(want)*(1+jitter)) + slack
		assert.GreaterOrEqual(t, got, low)
		assert.LessOrEqual(t, got, high)
	}

	t.Run("RUNS-101 an exponential job doubles its delay each attempt", func(t *testing.T) {
		t.Parallel()
		job := testJob("", 6, 5)
		job.RetryStrategy = RetryExponential
		within(t, scheduledRetryDelay(t, job, 1), 1*time.Second)
		within(t, scheduledRetryDelay(t, job, 3), 4*time.Second)
	})

	t.Run("RUNS-102 a fixed job waits the same delay on every attempt", func(t *testing.T) {
		t.Parallel()
		job := testJob("", 6, 5)
		job.RetryStrategy = RetryFixed
		within(t, scheduledRetryDelay(t, job, 1), 1*time.Second)
		within(t, scheduledRetryDelay(t, job, 4), 1*time.Second)
	})

	t.Run("RUNS-104 a custom job follows its configured delay list", func(t *testing.T) {
		t.Parallel()
		job := testJob("", 6, 5)
		job.RetryStrategy = RetryCustom
		job.RetryDelaysSecs = []int{2, 30}
		within(t, scheduledRetryDelay(t, job, 1), 2*time.Second)
		within(t, scheduledRetryDelay(t, job, 2), 30*time.Second)
		within(t, scheduledRetryDelay(t, job, 5), 30*time.Second)
	})

	t.Run("RUNS-104 a linear job grows its delay by one base each attempt", func(t *testing.T) {
		t.Parallel()
		job := testJob("", 6, 5)
		job.RetryStrategy = RetryLinear
		within(t, scheduledRetryDelay(t, job, 4), 4*time.Second)
	})

	t.Run("RUNS-101 a job with no strategy keeps exponential delays", func(t *testing.T) {
		t.Parallel()
		job := testJob("", 6, 5)
		within(t, scheduledRetryDelay(t, job, 3), 4*time.Second)
	})
}

// A retry's attempt count and next time travel in one write, so no crash or
// failed write can leave one without the other.
func TestRetryScheduleIsOneWrite(t *testing.T) {
	t.Parallel()

	execute := func(t *testing.T, writeErr error) []statusUpdateCall {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusBadGateway)
		}))
		t.Cleanup(server.Close)

		job := testJob(server.URL, 3, 5)
		store := &mockExecutorStore{}
		store.getJobFn = func(context.Context, string) (*domain.Job, error) { return job, nil }
		store.updateRunStatusFn = func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
			if to == domain.RunStateQueued {
				return writeErr
			}
			return nil
		}
		exec := newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client())
		exec.execute(context.Background(), testRun(1))
		return store.statusUpdates()
	}

	t.Run("PIPE-098 a retry writes the attempt count and the next time in one write", func(t *testing.T) {
		t.Parallel()
		calls := execute(t, nil)

		require.Len(t, calls, 1)
		assert.Equal(t, domain.RunStateRunning, calls[0].from)
		assert.Equal(t, domain.RunStateQueued, calls[0].to)
		assert.Equal(t, 2, calls[0].fields["attempt"])
		assert.Contains(t, calls[0].fields, "next_retry_at")
	})

	t.Run("PIPE-098 a failed retry write schedules nothing", func(t *testing.T) {
		t.Parallel()
		calls := execute(t, errors.New("connection reset"))

		require.Len(t, calls, 1, "no second write adds the attempt or the time on its own")
		assert.Equal(t, domain.RunStateQueued, calls[0].to)
	})
}
