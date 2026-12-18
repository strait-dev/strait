package worker

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// requirePanicEndsTheRun checks the last move asked of the store after a panic: it ends the run, from
// the state the row still holds.
func requirePanicEndsTheRun(t *testing.T, st *mockExecutorStore) {
	t.Helper()
	calls := st.statusUpdates()
	require.NotEmpty(t, calls, "no move ended the run")
	last := calls[len(calls)-1]
	assert.Equal(t, domain.RunStateRunning, last.from, "the run is still running in the store")
	assert.Equal(t, domain.RunStateDeadLetter, last.to)
	assert.Equal(t, "panic: store panic", last.fields["error"])
	assert.Equal(t, domain.FailureReasonSystemError, last.fields["failure_reason"])
}

// A run whose execution panics is ended by the process that claimed it, and the panic goes no further.
func TestPanicBeforeTheCallEndsTheRun(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-490 a panic before the call dead-letters the run and leaves the process up", func(t *testing.T) {
		t.Parallel()
		st := &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) { panic("store panic") }}
		exec := newLimitedExecutor(t, st, http.DefaultClient, func(*ExecutorConfig) {})

		require.NotPanics(t, func() { exec.executeClaimed(t.Context(), testRun(1), time.Now()) })

		requirePanicEndsTheRun(t, st)
	})
}
