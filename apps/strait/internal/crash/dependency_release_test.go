//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// dependencyReleaseBound is how long a held run may stay held once the process that ended its
// dependency is gone: the sweep's interval (5 s), a takeover of its leader lock by the other
// worker, and the claim and the call of the released run.
const dependencyReleaseBound = 90 * time.Second

// TestDependencyHeldRunSurvivesWorkerKill kills the worker that completed a dependency's run
// after the completion committed and before the callback that releases the runs held on it.
// Nothing but the sweep ever lists such a run again.
func TestDependencyHeldRunSurvivesWorkerKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
	defer cancel()

	s := Start(t, Config{
		Processes: jobKillProcesses(map[string]string{crashpoint.EnvVar: string(crashpoint.WorkerAfterComplete)}),
		Endpoint:  EndpointConfig{Dedupe: true},
	})
	dependencyJob, err := s.CreateJob(ctx, JobSpec{Name: "dependency"})
	require.NoError(t, err)
	dependentJob, err := s.CreateJob(ctx, JobSpec{Name: "dependent"})
	require.NoError(t, err)
	status, err := s.post(ctx, "/v1/jobs/"+dependentJob+"/dependencies", "", map[string]any{
		"depends_on_job_id": dependencyJob,
		"condition":         "completed",
	}, nil)
	require.NoError(t, err)
	require.Equal(t, http.StatusCreated, status)

	owner, survivor := s.Process("worker-1"), s.Process("worker-2")
	require.NoError(t, survivor.Pause())

	// The dependent run is created first, so its gate reads the dependency unmet and holds it.
	const key = "dependency-release-1"
	heldRun, err := s.TriggerRun(ctx, dependentJob, key)
	require.NoError(t, err)
	state, err := s.WaitRunStatus(ctx, heldRun, func(domain.RunStateName) bool { return true })
	require.NoError(t, err)
	require.Equal(t, domain.RunStateWaiting, state, "the dependent run must be held on its dependency")

	dependencyRun, err := s.TriggerRun(ctx, dependencyJob, key)
	require.NoError(t, err)
	wctx, wcancel := context.WithTimeout(ctx, time.Minute)
	defer wcancel()
	require.NoError(t, waitExit(wctx, owner))
	require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")
	require.Positive(t, owner.CrashpointHits()[crashpoint.WorkerAfterComplete], "kill point did not fire")

	t.Run("DEPREL-030 the dependency completed and the callback never ran, so the run is still held", func(t *testing.T) {
		dependencyState, err := s.WaitRunStatus(ctx, dependencyRun, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, dependencyState)
		var held string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, heldRun).Scan(&held))
		assert.Equal(t, string(domain.RunStateWaiting), held)
	})

	owner.SetEnv(crashpoint.EnvVar, "")
	require.NoError(t, owner.Start(ctx))
	require.NoError(t, survivor.Resume())

	t.Run("DEPREL-031 the sweep queues the held run and it completes", func(t *testing.T) {
		rctx, rcancel := context.WithTimeout(ctx, dependencyReleaseBound)
		defer rcancel()
		final, err := s.WaitRunStatus(rctx, heldRun, isTerminal)
		require.NoError(t, err, "the held run was never released")
		assert.Equal(t, domain.RunStateCompleted, final)
		assert.Equal(t, 1, s.Endpoint.Effects()[heldRun], "effects at the endpoint")
	})

	// Both runs share a key, which is how the dependent run finds the dependency's, so the
	// harness's one-run-per-key check does not apply; the effects count each run once.
	assert.Equal(t, 1, s.Endpoint.Effects()[dependencyRun], "effects of the dependency run")
	assert.Equal(t, 1, s.Endpoint.Effects()[heldRun], "effects of the released run")
}
