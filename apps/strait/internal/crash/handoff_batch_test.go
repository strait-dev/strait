//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
)

// handoffBatchRuns is how many two-step chains end their first step together, so that a
// handoff worker takes several of them at once.
const handoffBatchRuns = 40

// handoffBatchBound is how long the chains may take to finish after the kill: the
// step_advance timer of each first step comes 5 s after its run ended, the timer driver's
// pass, and the claim and the call of each second step.
const handoffBatchBound = 2 * time.Minute

// TestPipelineKilledBeforeHandoffBatch kills the engine after a handoff worker took a batch
// of finished first steps from its queue and before it handed any on. Each job run's end
// committed with a step_advance timer for its step, so the timers start every second step,
// once, and no call that begins after the kill repeats.
//
// The kill ends the whole process, not only the handoff worker. The first steps are still
// ending when it fires, so a first step whose call was answered and whose end had not
// committed is called again by its lease retry, with the same key and one effect: the
// at-least-once contract of DUR-029 and DUR-030. A worker that took one finished step alone
// hands it on without reaching the kill point, so a second step can be in its call then too.
// Only a call that the kill cut off may repeat.
func TestPipelineKilledBeforeHandoffBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	watchPipelines(t, s)
	chain, err := s.CreateChain(ctx, "handoff-batch", 2)
	require.NoError(t, err)

	owner, survivor := s.Process("engine-1"), s.Process("engine-2")
	require.NoError(t, survivor.Pause())
	owner.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerBeforeHandoffBatch))
	require.NoError(t, owner.Restart(ctx))
	owner.UnsetEnv(crashpoint.EnvVar)

	// The calls of the first steps are held, so they end together when released.
	s.Endpoint.Hold()
	accepted := make(map[string]string, handoffBatchRuns)
	for i := range handoffBatchRuns {
		key := fmt.Sprintf("handoff-batch-%02d", i)
		runID, err := s.TriggerPipeline(ctx, chain, key)
		require.NoError(t, err)
		accepted[key] = runID
	}
	require.Eventually(t, func() bool { return len(s.Endpoint.Calls()) >= 4 }, time.Minute, 50*time.Millisecond,
		"the first steps did not reach the endpoint")
	s.Endpoint.Release()

	wctx, wcancel := context.WithTimeout(ctx, time.Minute)
	defer wcancel()
	require.NoError(t, waitExit(wctx, owner))
	require.True(t, owner.SelfKilled(), "engine-1 exited without its kill point")
	require.Positive(t, owner.CrashpointHits()[crashpoint.WorkerBeforeHandoffBatch], "kill point did not fire")

	// No engine runs here, so each attempt began before this time or after the kill.
	var killedAt time.Time
	require.NoError(t, s.DB.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&killedAt))
	require.NoError(t, owner.Start(ctx))
	require.NoError(t, survivor.Resume())

	t.Run("PIPE-257 the step_advance timers hand on the batch the kill lost and each chain completes once", func(t *testing.T) {
		rep, err := s.WaitPipelinesFinished(ctx, accepted, handoffBatchBound)
		require.NoError(t, err, "the chains did not finish after the kill")
		t.Logf("pipelines: %s", rep)
		assert.Zero(t, rep.Lost(), "no chain is lost: %v", rep.Problems())
		assert.Equal(t, handoffBatchRuns, rep.Finished)
		assert.Empty(t, rep.NotCompleted)
		assert.Empty(t, rep.RepeatedStepStarts, "no step starts twice")
		t.Logf("calls repeated by a lease retry after the kill: %v", rep.Jobs.RepeatedCallKeys)
		for key := range rep.Jobs.RepeatedCallKeys {
			got := repeatedCall(ctx, t, s, key)
			assert.True(t, got.firstStartedAt.Before(killedAt),
				"job run %s of step %s: a call that began after the kill repeated", key, got.step)
			assert.False(t, got.firstSucceeded,
				"job run %s: called again after its first attempt was saved as succeeded", key)
			assert.Equal(t, 1, got.succeeded, "job run %s: attempts saved as succeeded", key)
			assert.Equal(t, 1, s.Endpoint.Effects()[key], "job run %s: effects at the endpoint", key)
		}
	})
}

// repeatedRun is what the database says about a job run whose call repeated.
type repeatedRun struct {
	step           string
	succeeded      int
	firstStartedAt time.Time
	firstSucceeded bool
}

// repeatedCall reads the step of a job run, how many of its attempts were saved as succeeded,
// when its first attempt began, and whether that one was.
func repeatedCall(ctx context.Context, t *testing.T, s *Stack, runID string) repeatedRun {
	t.Helper()
	var got repeatedRun
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT coalesce((SELECT step_ref FROM pipeline_step_runs WHERE job_run_id = $1 LIMIT 1), ''),
		       (SELECT count(*) FROM run_attempts WHERE run_id = $1 AND outcome = 'succeeded'),
		       (SELECT started_at FROM run_attempts WHERE run_id = $1 AND attempt_number = 1),
		       EXISTS (SELECT 1 FROM run_attempts
		               WHERE run_id = $1 AND attempt_number = 1 AND outcome = 'succeeded')`,
		runID).Scan(&got.step, &got.succeeded, &got.firstStartedAt, &got.firstSucceeded))
	return got
}
