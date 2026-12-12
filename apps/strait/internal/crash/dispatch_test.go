//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// idempotencyKeys returns the distinct dedupe keys that calls carried.
func idempotencyKeys(calls []Call) []string {
	keys := make([]string, 0, len(calls))
	for _, c := range calls {
		keys = append(keys, c.IdempotencyKey)
	}
	slices.Sort(keys)
	return slices.Compact(keys)
}

// succeededAttempts counts the attempts of a run that were saved as succeeded.
func succeededAttempts(ctx context.Context, t *testing.T, s *Stack, runID string) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRow(ctx,
		`SELECT count(*) FROM run_attempts WHERE run_id = $1 AND outcome = 'succeeded'`, runID).Scan(&n))
	return n
}

// TestDispatchKilledBeforeResultSaved kills the worker after the customer's
// code ran and before the result is written, so the next owner has to call
// again without knowing whether the first call had its effect.
func TestDispatchKilledBeforeResultSaved(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")

	// runKilledAt triggers one run with only the owner polling, lets the owner
	// die at point, and returns the run once the survivor completed it.
	runKilledAt := func(t *testing.T, jobID, key string, point crashpoint.Point) string {
		t.Helper()
		require.NoError(t, survivor.Pause())
		owner.SetEnv(crashpoint.EnvVar, string(point))
		require.NoError(t, owner.Restart(ctx))
		owner.UnsetEnv(crashpoint.EnvVar)
		runID, err := s.TriggerRun(ctx, jobID, key)
		require.NoError(t, err)
		wctx, wcancel := context.WithTimeout(ctx, time.Minute)
		defer wcancel()
		require.NoError(t, waitExit(wctx, owner))
		require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")
		require.NoError(t, survivor.Resume())
		status, err := s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateCompleted, status)
		return runID
	}

	jobID, err := s.CreateJob(ctx, JobSpec{Name: "unsaved-result"})
	require.NoError(t, err)
	runID := runKilledAt(t, jobID, "unsaved-1", crashpoint.WorkerAfterDispatch)
	calls := s.Endpoint.CallsFor(runID)

	t.Run("DISP-159 a run killed after the endpoint answered is called again with the same key", func(t *testing.T) {
		require.GreaterOrEqual(t, len(calls), 2, "the next owner did not make the call again")
		keys := idempotencyKeys(calls)
		require.Len(t, keys, 1, "calls carried different keys")
		assert.NotEmpty(t, keys[0])
	})
	t.Run("DUR-018 the repeated job call has no second effect and the result is saved once", func(t *testing.T) {
		assert.Equal(t, 1, s.Endpoint.Effects()[runID], "effects at the endpoint")
		assert.Equal(t, 1, succeededAttempts(ctx, t, s, runID), "attempts saved as succeeded")
	})

	t.Run("DISP-075 the fallback call and the redelivery after a crash send the primary call's key", func(t *testing.T) {
		// The fallback is tried when the primary asks to be tried later, not on its server error.
		primary := s.NewGate()
		primary.FailWith(http.StatusTooManyRequests)
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "fallback-key"}, JobOptions{
			EndpointURL: primary.URL(),
			Fields:      map[string]any{"fallback_endpoint_url": s.Endpoint.URL()},
		})
		require.NoError(t, err)

		// The kill lands before the completion write, after the fallback answered.
		runID := runKilledAt(t, jobID, "fallback-1", crashpoint.WorkerBeforeComplete)

		toPrimary, toFallback := primary.CallsFor(runID), s.Endpoint.CallsFor(runID)
		require.GreaterOrEqual(t, len(toPrimary), 2, "the primary was not called again")
		require.GreaterOrEqual(t, len(toFallback), 2, "the fallback was not called again")
		keys := idempotencyKeys(append(toPrimary, toFallback...))
		require.Len(t, keys, 1, "calls carried different keys")
		assert.NotEmpty(t, keys[0])
		assert.Equal(t, 1, s.Endpoint.Effects()[runID], "effects at the fallback")
	})
}
