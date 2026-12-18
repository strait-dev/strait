package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// A run that only looks finished in memory is still running in the store. The move that ends it after
// a panic names that state: from any other it is refused, and the run waits for its lease.
func TestPanicWhileTheEndIsWrittenEndsTheRun(t *testing.T) {
	t.Parallel()
	for name, tc := range map[string]struct {
		answer   int
		deadline time.Duration
	}{
		"RUNS-491 a completion": {answer: http.StatusOK},
		"RUNS-491 a last error": {answer: http.StatusInternalServerError},
		"RUNS-491 a timeout":    {answer: http.StatusOK, deadline: -time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(tc.answer) }))
			t.Cleanup(server.Close)
			run := testRun(1)
			if tc.deadline != 0 {
				run.DeadlineAt = new(time.Now().Add(tc.deadline))
			}
			var panicked atomic.Bool
			st := &mockExecutorStore{
				getJobFn: func(context.Context, string) (*domain.Job, error) { return testJob(server.URL, 1, 30), nil },
				updateRunStatusFn: func(_ context.Context, _ string, _, to domain.RunStateName, _ map[string]any) error {
					if to.IsFinal() && panicked.CompareAndSwap(false, true) {
						panic("store panic")
					}
					return nil
				},
			}
			exec := newLimitedExecutor(t, st, server.Client(), func(*ExecutorConfig) {})

			require.NotPanics(t, func() { exec.executeClaimed(t.Context(), run, time.Now()) })

			require.True(t, panicked.Load())
			require.Len(t, st.statusUpdates(), 2, "the move that panicked and the one that ends the run")
			requirePanicEndsTheRun(t, st)
		})
	}
}
