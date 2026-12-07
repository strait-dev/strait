//go:build crash

package crash

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/domain"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTriggersChainSurvivesAKilledWorker kills the worker that owes a chain: once
// right after the run's final write, before anything was chained, and once while
// it is creating the chained workflow run.
func TestTriggersChainSurvivesAKilledWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil)})
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")
	// A chain starts only for a project that accepts runs, which needs its row.
	_, err := s.DB.Exec(ctx, `INSERT INTO projects (id, name) VALUES ($1, 'crash')`, s.ProjectID())
	require.NoError(t, err)

	count := func(t *testing.T, query string, args ...any) int {
		t.Helper()
		var n int
		require.NoError(t, s.DB.QueryRow(ctx, query, args...).Scan(&n))
		return n
	}
	wait := func(t *testing.T, bound time.Duration, query string, args ...any) {
		t.Helper()
		require.Eventually(t, func() bool { return count(t, query, args...) > 0 }, bound, 100*time.Millisecond)
	}
	const owed = `SELECT count(*) FROM run_chains WHERE run_id = $1`
	const settled = `SELECT 1 - count(*) FROM run_chains WHERE run_id = $1`

	t.Run("RUNS-266 a chain survives a worker killed right after the run's final write", func(t *testing.T) {
		target, err := s.CreateJob(ctx, JobSpec{Name: "chained-job"})
		require.NoError(t, err)
		source, err := s.CreateJobWith(ctx, JobSpec{Name: "chains-to-job"},
			JobOptions{Fields: map[string]any{"on_complete_trigger_job": "chained-job"}})
		require.NoError(t, err)

		require.NoError(t, s.PauseOutsideReaperCycle(ctx, survivor))
		owner.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerAfterComplete))
		require.NoError(t, owner.Restart(ctx))
		owner.UnsetEnv(crashpoint.EnvVar)
		runID, err := s.TriggerRun(ctx, source, "chain-1")
		require.NoError(t, err)
		require.NoError(t, waitExit(ctx, owner))
		require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")

		status, err := s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateCompleted, status)
		require.Zero(t, count(t, `SELECT count(*) FROM runs WHERE definition_id = $1`, target),
			"the kill came after the chain was started")
		assert.Equal(t, 1, count(t, owed, runID), "the final write did not record the chain")

		require.NoError(t, survivor.Resume())
		wait(t, recoveryBound, settled, runID)
		require.NoError(t, owner.Start(ctx))

		runs, err := s.JobRuns(ctx, target)
		require.NoError(t, err)
		require.Len(t, runs, 1)
		got, err := s.WaitRunStatus(ctx, runs[0].ID, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, got)
	})

	t.Run("RUNS-266 a chained workflow whose start is killed is started once", func(t *testing.T) {
		step, err := s.CreateJob(ctx, JobSpec{Name: "chained-step"})
		require.NoError(t, err)
		var wf struct {
			ID string `json:"id"`
		}
		status, err := s.post(ctx, "/v1/workflows/", "", map[string]any{
			"project_id": s.ProjectID(), "name": "chained-workflow", "slug": "chained-workflow",
			"steps": []map[string]any{{"step_ref": "only", "job_id": step}},
		}, &wf)
		require.NoError(t, err)
		require.Equal(t, http.StatusCreated, status)
		source, err := s.CreateJobWith(ctx, JobSpec{Name: "chains-to-workflow"},
			JobOptions{Fields: map[string]any{"on_complete_trigger_workflow": "chained-workflow"}})
		require.NoError(t, err)

		gate, err := s.HoldRelayAt(ctx, RelayPoint{
			table: "workflow_runs", timing: "AFTER INSERT", level: "ROW",
			when: fmt.Sprintf("WHEN (NEW.workflow_id = '%s')", uuid.MustParse(wf.ID)),
		})
		require.NoError(t, err)
		require.NoError(t, s.PauseOutsideReaperCycle(ctx, survivor))
		runID, err := s.TriggerRun(ctx, source, "chain-2")
		require.NoError(t, err)
		backend, err := gate.WaitHeld(ctx)
		require.NoError(t, err)
		require.NoError(t, owner.Kill())
		require.NoError(t, gate.Remove(ctx))
		require.NoError(t, s.WaitBackendGone(ctx, backend))

		const workflowRuns = `SELECT count(*) FROM workflow_runs WHERE workflow_id = $1`
		require.Zero(t, count(t, workflowRuns, wf.ID), "the killed start committed")
		assert.Zero(t, count(t, `SELECT count(*) FROM trigger_keys WHERE key = $1`, "chain:"+runID),
			"the killed start kept its key")

		require.NoError(t, survivor.Resume())
		// The survivor takes the chain once the dead worker's claim lapses.
		wait(t, 4*time.Minute, settled, runID)
		require.NoError(t, owner.Start(ctx))

		assert.Equal(t, 1, count(t, workflowRuns, wf.ID))
		wait(t, recoveryBound, `SELECT count(*) FROM workflow_runs WHERE workflow_id = $1 AND status = 'completed'`, wf.ID)
	})
}
