//go:build integration

package store_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil/tracelog"
	"strait/internal/testutil/tracelog/wftrace"
)

// A save is taken only inside what its caller is bound to: the environment of its call token, and on a worker
// stream the task the worker holds. A save bound to another environment of the same project, from another worker,
// or naming the task of another run is refused as a lost claim and writes nothing; the save of the call itself
// is taken. The refused saves change nothing the model holds.
func TestConform_SaveWorkflowSteps_EnvironmentAndTaskOfTheCaller_WFL027(t *testing.T) {
	t.Parallel()
	j := newJournalDB(t)
	r := trace(t)
	run, claim := j.running(t, j.project, j.workflow, j.version, r)
	other, _ := j.running(t, j.project, j.workflow, j.version, nil)
	env, otherEnv := newID(), newID()
	worker, task, otherTask := "worker-"+newID(), newID(), newID()
	for _, query := range []struct {
		sql  string
		args []any
	}{
		{`UPDATE run_attempts SET environment_id = $2 WHERE run_id = $1`, []any{run, env}},
		{`INSERT INTO workers (id, project_id) VALUES ($1, $2)`, []any{worker, j.project}},
		{
			`INSERT INTO worker_tasks (id, worker_id, run_id, project_id) VALUES ($1, $2, $3, $4), ($5, $2, $6, $4)`,
			[]any{task, worker, run, j.project, otherTask, other},
		},
	} {
		_, err := j.Pool.Exec(t.Context(), query.sql, query.args...)
		require.NoError(t, err, query.sql)
	}
	saveAs := func(environment, workerID, assignment string) store.WorkflowSaveAnswer {
		save := j.save(run, claim, -1, stepWrite("charge", `1`))
		save.EnvironmentID, save.WorkerID, save.AssignmentID = environment, workerID, assignment
		return j.saveOne(t, save)
	}
	rows := func() int {
		var n int
		require.NoError(t, j.Pool.QueryRow(t.Context(), `SELECT count(*) FROM workflow_run_steps WHERE run_id = $1`, run).Scan(&n))
		return n
	}

	t.Run("WFL-027 a save bound to another environment of the project is refused", func(t *testing.T) {
		assert.Equal(t, store.WorkflowClaimLost, saveAs(otherEnv, "", "").Verdict)
		assert.Zero(t, rows())
		see(t, r)
	})
	t.Run("WFL-027 a save from a worker that does not hold the task is refused", func(t *testing.T) {
		assert.Equal(t, store.WorkflowClaimLost, saveAs(env, "worker-"+newID(), task).Verdict)
		assert.Zero(t, rows())
		see(t, r)
	})
	t.Run("WFL-027 a save naming the task of another run is refused", func(t *testing.T) {
		assert.Equal(t, store.WorkflowClaimLost, saveAs(env, worker, otherTask).Verdict)
		assert.Zero(t, rows())
		see(t, r)
	})
	t.Run("WFL-027 the save of the call in its environment from its worker is taken", func(t *testing.T) {
		assert.Equal(t, store.WorkflowSaved, saveAs(env, worker, task).Verdict)
		assert.Equal(t, 1, rows())
		record(t, r, "Save", []any{1}, wftrace.Step("1", 1))
	})

	tracelog.Conform(t, r.Log(), workflowCall)
}
