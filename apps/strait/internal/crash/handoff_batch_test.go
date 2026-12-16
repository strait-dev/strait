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
// once, and no customer call repeats.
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
		assert.Empty(t, rep.Jobs.RepeatedCallKeys, "no customer call repeats")
	})
}
