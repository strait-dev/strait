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

type chainedOutcome struct {
	// Chained is how many runs the source run started.
	Chained int
	// Records is how many pending-chain rows the source run still has.
	Records int
	// Source is the state of the source run.
	Source string
}

func readChain(ctx context.Context, t *testing.T, s *Stack, sourceRunID string) chainedOutcome {
	t.Helper()
	var out chainedOutcome
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM runs WHERE parent_run_id = $1),
		       (SELECT count(*) FROM run_chains WHERE run_id = $1),
		       (SELECT state FROM runs WHERE id = $1)`, sourceRunID).Scan(&out.Chained, &out.Records, &out.Source))
	return out
}

// TestJobChainAcrossCrash kills the worker after the move that ends a run committed and before the
// worker started what the run chains to. The move recorded the chain, so the chain relay of the next
// process starts it, once.
func TestJobChainAcrossCrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	s := Start(t, Config{Processes: []ProcessSpec{{Name: "api", Mode: ModeAPI}, {Name: "worker-1", Mode: ModeWorker}}})
	worker := s.Process("worker-1")

	t.Run("RUNS-236 a chain survives a crash between the commit that ends the run and its start", func(t *testing.T) {
		// A chain starts only in a project that exists and is not suspended, so the stack's project
		// needs its row.
		_, err := s.DB.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, $2) ON CONFLICT (id) DO NOTHING`,
			s.ProjectID(), "job chain crash")
		require.NoError(t, err)
		nextID, err := s.CreateJob(ctx, JobSpec{Name: "chain-next"})
		require.NoError(t, err)
		firstID, err := s.CreateJobWith(ctx, JobSpec{Name: "chain-first"},
			JobOptions{Fields: map[string]any{"on_complete_trigger_job": "chain-next"}})
		require.NoError(t, err)

		point := crashpoint.WorkerAfterComplete
		worker.SetEnv(crashpoint.EnvVar, string(point))
		require.NoError(t, worker.Restart(ctx))
		runID, err := s.TriggerRun(ctx, firstID, "chain-first-1")
		require.NoError(t, err)

		require.Eventually(t, func() bool { return worker.CrashpointHits()[point] > 0 && !worker.Running() },
			time.Minute, 100*time.Millisecond, "the worker never reached the kill point")
		assert.Equal(t, chainedOutcome{Source: string(domain.RunStateCompleted), Records: 1}, readChain(ctx, t, s, runID),
			"the run ended, nothing started, and the move recorded the chain")

		worker.UnsetEnv(crashpoint.EnvVar)
		ensureRunning(ctx, t, worker)
		require.Eventually(t, func() bool { return readChain(ctx, t, s, runID).Chained > 0 },
			2*time.Minute, 500*time.Millisecond, "the chain was lost: %+v", readChain(ctx, t, s, runID))

		var chainedRunID, chainedJobID string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT id::text, definition_id::text FROM runs WHERE parent_run_id = $1`, runID).
			Scan(&chainedRunID, &chainedJobID))
		assert.Equal(t, nextID, chainedJobID)
		bounded, cancelBounded := context.WithTimeout(ctx, 30*time.Second)
		defer cancelBounded()
		status, err := s.WaitRunStatus(bounded, chainedRunID, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, status)

		require.NoError(t, sleepCtx(ctx, 12*time.Second))
		assert.Equal(t, chainedOutcome{Source: string(domain.RunStateCompleted), Chained: 1}, readChain(ctx, t, s, runID),
			"exactly one chained run, and the record is gone")
	})
}
