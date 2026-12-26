package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

// Every attempt of a run carries the same deadline in the same format: the run's own end when that is earlier than
// the end of the attempt, on the clock of the database (RUNS-232, DISP-079).
func TestDeadlineSameOnEveryAttempt_RUNS232(t *testing.T) {
	t.Parallel()
	var mu sync.Mutex
	var headers []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers = append(headers, r.Header.Get(dispatch.HeaderDeadline))
		mu.Unlock()
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)
	job := testJob(server.URL, 3, 30)
	store := &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil }}
	deadline := time.Now().Add(20 * time.Second).Truncate(time.Millisecond)

	for attempt := 1; attempt <= 3; attempt++ {
		run := testRun(attempt)
		run.DeadlineAt = &deadline
		newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client()).execute(context.Background(), run)
	}

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, headers, 3, "one call for each attempt")
	for _, header := range headers {
		at, err := time.Parse(dispatch.DeadlineFormat, header)
		require.NoError(t, err, "every attempt sends the one format")
		assert.True(t, deadline.Equal(at), "attempt header %s is the deadline of the run %s", header, deadline.UTC().Format(dispatch.DeadlineFormat))
	}
	assert.Equal(t, headers[0], headers[1])
	assert.Equal(t, headers[1], headers[2])
}

// An endpoint that refuses the signature answers 401: the run ends at once, not retried, with attempts
// left (DISP-146).
func TestRefusedSignatureEndsTheRunAtOnce_DISP146(t *testing.T) {
	t.Parallel()
	server, calls := errorEndpoint(t, http.StatusUnauthorized, "")
	job := testJob(server.URL, 3, 30)
	store := &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) { return job, nil }}
	run := testRun(1)

	newTestExecutor(t, store, &mockExecQueue{}, time.Hour, server.Client()).execute(context.Background(), run)

	assert.EqualValues(t, 1, calls.Load(), "no second call")
	moves := store.statusUpdates()
	require.Len(t, moves, 1)
	assert.Equal(t, domain.RunStateDeadLetter, moves[0].to, "a rejection that is not retried ends the run at once")
	assert.Equal(t, domain.FailureReasonNonRetryable, moves[0].fields["failure_reason"])
}
