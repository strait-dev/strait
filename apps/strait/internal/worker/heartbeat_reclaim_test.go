package worker

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil/tasks"
)

// An attempt that stalls past its lease can be claimed again by the same process. Its end must not
// take the heartbeats of the attempt that replaced it: the reaper would then take that one back
// while its call is open, and the customer would be called a third time.
func TestHeartbeatOfAReclaimedRunOutlivesTheOldAttempt(t *testing.T) {
	t.Parallel()

	t.Run("RUNS-274 the end of a stalled attempt leaves the beats of the one that replaced it", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int32
		called := make(chan int32, 2)
		release := map[int32]chan struct{}{1: make(chan struct{}), 2: make(chan struct{})}
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			call := calls.Add(1)
			called <- call
			<-release[call]
			_, _ = w.Write([]byte(`{"ok": true}`))
		}))
		defer ts.Close()

		store := &mockExecutorStore{getJobFn: func(context.Context, string) (*domain.Job, error) {
			return testJob(ts.URL, 3, 30), nil
		}}
		pool := NewPool(2)
		t.Cleanup(func() { _ = pool.Shutdown(context.Background()) })
		exec := NewExecutor(ExecutorConfig{
			JWTSigningKey: testRunTokenKey, Pool: pool, Queue: &mockExecQueue{}, Store: store,
			HTTPClient: ts.Client(), PollInterval: time.Hour, HeartbeatInterval: time.Hour,
		})

		wg := tasks.New(t)
		stalled, current := testRun(1), testRun(2)
		stalled.ClaimGeneration, current.ClaimGeneration = 1, 2
		oldEnded := make(chan struct{})
		wg.Go(func() {
			defer close(oldEnded)
			exec.execute(context.Background(), stalled)
		})
		require.Equal(t, int32(1), <-called)
		wg.Go(func() { exec.execute(context.Background(), current) })
		require.Equal(t, int32(2), <-called)

		close(release[1])
		<-oldEnded
		ids, claims := exec.heartbeat.activeRuns()
		assert.Equal(t, []string{current.ID}, ids, "the attempt whose call is open still beats")
		assert.Equal(t, map[string]int64{current.ID: 2}, claims)

		close(release[2])
		wg.Wait()
		assert.Zero(t, exec.heartbeat.ActiveCount())
	})

	t.Run("RUNS-274 a run with two attempts beats once, for the newer claim", func(t *testing.T) {
		t.Parallel()
		h := NewHeartbeatSender(&cancelAwareHeartbeatStore{canceled: []string{"run-1"}}, time.Hour)
		var stopped []int64
		for _, generation := range []int64{4, 3} {
			h.RegisterClaim("run-1", generation)
			h.StopWhenCanceled("run-1", generation, func() { stopped = append(stopped, generation) })
		}

		ids, claims := h.activeRuns()
		assert.Equal(t, []string{"run-1"}, ids)
		assert.Equal(t, map[string]int64{"run-1": 4}, claims)

		h.flush(t.Context())
		assert.ElementsMatch(t, []int64{3, 4}, stopped, "a cancel stops the calls of both")
	})
}
