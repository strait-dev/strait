//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// TestRunLosingEveryAttemptEndsDeadLetterCrash kills the only worker after the
// endpoint answered, on every attempt of a run. The reaper requeues the run
// each time it finds it stale, until the last attempt is spent: then the run
// ends instead of waiting for another one.
func TestRunLosingEveryAttemptEndsDeadLetterCrash(t *testing.T) {
	const maxAttempts = 3
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{
		Processes: []ProcessSpec{{Name: "api", Mode: ModeAPI}, {Name: "worker-1", Mode: ModeWorker}},
		Endpoint:  EndpointConfig{Dedupe: true},
	})
	worker := s.Process("worker-1")
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "crash-every-attempt", MaxAttempts: maxAttempts})
	require.NoError(t, err)
	runID, err := s.TriggerRun(ctx, jobID, "crash-every-attempt-1")
	require.NoError(t, err)

	// Every attempt dies after the customer's code ran and before its result is
	// saved. Each restart arms the point again, and the next claim is the
	// reaper's requeue of the run it found stale.
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		worker.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerAfterDispatch)+"=1")
		require.NoError(t, worker.Restart(ctx), "attempt %d", attempt)
		wctx, wcancel := context.WithTimeout(ctx, recoveryBound)
		require.NoError(t, waitExit(wctx, worker), "attempt %d: the worker did not claim the run", attempt)
		wcancel()
		require.True(t, worker.SelfKilled(), "attempt %d: the worker exited without its kill point", attempt)
	}
	worker.UnsetEnv(crashpoint.EnvVar)
	require.NoError(t, worker.Start(ctx))

	status, err := s.WaitRunStatus(ctx, runID, isTerminal)
	require.NoError(t, err)
	callsAtEnd := len(s.Endpoint.CallsFor(runID))

	t.Run("DUR-061 a run that crashes on every attempt ends dead_letter with reason crash", func(t *testing.T) {
		assert.Equal(t, domain.RunStateDeadLetter, status)
		var reason string
		var attempt int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT COALESCE(failure_reason, ''), attempt FROM runs WHERE id = $1`, runID).Scan(&reason, &attempt))
		assert.Equal(t, string(domain.FailureReasonCrash), reason)
		assert.Equal(t, maxAttempts, attempt)
	})

	t.Run("DUR-061 the run called the endpoint once per attempt, with one key and one effect", func(t *testing.T) {
		calls := s.Endpoint.CallsFor(runID)
		assert.Len(t, calls, maxAttempts)
		keys := idempotencyKeys(calls)
		require.Len(t, keys, 1, "calls carried different keys")
		assert.NotEmpty(t, keys[0])
		assert.Equal(t, 1, s.Endpoint.Effects()[runID])
	})

	t.Run("RUNS-269 a requeue that spends the last attempt does not wait for another", func(t *testing.T) {
		// Two more reaper cycles at the short lease: nothing starts the run again.
		require.NoError(t, sleepCtx(ctx, 2*(4*time.Second+time.Second)))
		assert.Len(t, s.Endpoint.CallsFor(runID), callsAtEnd, "the endpoint was called after the run ended")
		var state string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, runID).Scan(&state))
		assert.Equal(t, string(domain.RunStateDeadLetter), state)
		var attempts int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM run_attempts WHERE run_id = $1`, runID).Scan(&attempts))
		assert.LessOrEqual(t, attempts, maxAttempts)
	})
}
