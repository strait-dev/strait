package worker

import (
	"context"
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
