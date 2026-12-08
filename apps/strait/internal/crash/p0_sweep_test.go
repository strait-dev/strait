//go:build crash

package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"strait/internal/crashpoint"

	"github.com/stretchr/testify/require"
)

// sweepPoints are the kill points of the run path the kill mixes arm. Random
// kills reach them only by chance, so each is also armed on its own and driven
// until it kills its process. QueueBeforeEnqueueExisting, the idempotency
// points of the API and the event wait timeout belong to their own tests.
var sweepPoints = []crashpoint.Point{
	crashpoint.QueueBeforeEnqueueCommit,
	crashpoint.WorkerAfterClaim,
	crashpoint.WorkerBeforeDispatch,
	crashpoint.WorkerAfterDispatch,
	crashpoint.WorkerBeforeComplete,
	crashpoint.WorkerAfterComplete,
	crashpoint.WorkerBeforeRetrySchedule,
	crashpoint.WorkerAfterRetrySchedule,
	crashpoint.WorkerBeforeCompletionBatch,
	crashpoint.WorkerAfterCompletionBatch,
	crashpoint.SchedulerBeforeStaleMoves,
	crashpoint.SchedulerAfterStaleMoves,
}

// sweepBurst is how many runs finish together to make a completion batch.
const sweepBurst = 10

// sweepWait bounds the wait for one point. A point that is driven fires in seconds; the stale
// points wait for a heartbeat to age past the lease and for a reaper cycle.
func sweepWait() time.Duration {
	if productionLease() {
		return 5 * time.Minute
	}
	return 90 * time.Second
}

// sweepKillPoints kills a process of a kill mix at every point of sweepPoints,
// under whatever load the caller runs, and returns the runs it triggered keyed
// by idempotency key. Only the armed point can end a process during the sweep;
// it leaves every process running and armed as its spec says.
func sweepKillPoints(ctx context.Context, t *testing.T, s *Stack) map[string]string {
	t.Helper()
	gate := s.NewGate()
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "kill-sweep"}, JobOptions{EndpointURL: gate.URL()})
	require.NoError(t, err)
	api, victim, other := s.Process("api"), s.Process("worker-1"), s.Process("worker-2")

	accepted := make(map[string]string)
	triggers := 0
	// A trigger the armed point cut off has no run ID and is not accepted.
	trigger := func(n int) {
		tctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		for range n {
			key := fmt.Sprintf("sweep-%d", triggers)
			triggers++
			if runID, err := s.TriggerRun(tctx, jobID, key); err == nil {
				accepted[key] = runID
			}
		}
	}
	// waitCalls waits for n more calls; a process that died makes no more.
	waitCalls := func(n int) {
		wctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		seen := len(gate.Calls())
		trigger(n)
		_, _ = gate.WaitCalls(wctx, seen+n)
	}

	for _, p := range s.Processes() {
		p.SetEnv(crashpoint.EnvVar, "")
		require.NoError(t, p.Restart(ctx))
	}
	for _, point := range sweepPoints {
		t.Run("kill sweep "+string(point)+" fires (DUR-018)", func(t *testing.T) {
			target, env := victim, map[string]string{crashpoint.EnvVar: string(point)}
			drive := func() { trigger(1) }
			switch point {
			case crashpoint.QueueBeforeEnqueueCommit:
				target = api
			case crashpoint.WorkerBeforeRetrySchedule, crashpoint.WorkerAfterRetrySchedule:
				drive = func() {
					gate.Fail(true)
					trigger(1)
				}
			case crashpoint.WorkerBeforeCompletionBatch, crashpoint.WorkerAfterCompletionBatch:
				// The widest window the configuration allows.
				env["WORKER_COMPLETION_WINDOW"] = "5ms"
				drive = func() {
					gate.Hold()
					waitCalls(sweepBurst)
					gate.Release()
				}
			case crashpoint.SchedulerBeforeStaleMoves, crashpoint.SchedulerAfterStaleMoves:
				// The runs the other worker holds when it dies go stale.
				require.NoError(t, victim.Kill())
				gate.Hold()
				waitCalls(sweepBurst)
				require.NoError(t, other.Kill())
				gate.Release()
				drive = func() {}
			default:
				// The other points are on the worker's run path, which a trigger drives.
			}
			require.NoError(t, target.Kill())
			// The armed worker is the only one, so the work reaches it.
			if target == victim {
				require.NoError(t, other.Kill())
			}
			for key, value := range env {
				target.SetEnv(key, value)
			}
			// A point that does not fire leaves the processes as the next one needs them.
			defer func() {
				gate.Fail(false)
				gate.Release()
				target.UnsetEnv("WORKER_COMPLETION_WINDOW")
				target.SetEnv(crashpoint.EnvVar, "")
				if err := target.Restart(ctx); err != nil {
					t.Errorf("restart %s: %v", target.Name(), err)
				}
				if !other.Running() {
					if err := other.Start(ctx); err != nil {
						t.Errorf("start %s: %v", other.Name(), err)
					}
				}
			}()

			fireKillPoint(ctx, t, target, point, drive)
		})
	}
	for _, p := range s.Processes() {
		p.UnsetEnv(crashpoint.EnvVar)
		require.NoError(t, p.Restart(ctx))
	}
	return accepted
}

// fireKillPoint starts the armed process p and drives it until it dies at point.
func fireKillPoint(ctx context.Context, t *testing.T, p *Process, point crashpoint.Point, drive func()) {
	t.Helper()
	before := p.CrashpointHits()[point]
	// A process that finds work when it starts can die before it is ready.
	if err := p.Start(ctx); err != nil {
		require.True(t, p.SelfKilled(), "start %s: %v", p.Name(), err)
	}
	deadline := time.Now().Add(sweepWait())
	for p.Running() {
		require.True(t, time.Now().Before(deadline), "kill point %s did not fire within %s", point, sweepWait())
		require.NoError(t, ctx.Err())
		drive()
		select {
		case <-p.Exited():
		case <-time.After(time.Second):
		}
	}
	require.Greater(t, p.CrashpointHits()[point], before, "%s exited without reaching %s", p.Name(), point)
}
