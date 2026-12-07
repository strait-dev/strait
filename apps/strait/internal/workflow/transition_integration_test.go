//go:build integration

package workflow_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// endStep reports the job run of a running step as ended, the way the worker does.
func (s *timerStack) endStep(ctx context.Context, step *domain.WorkflowStepRun, status domain.RunStateName, result json.RawMessage) error {
	return s.callback.OnJobRunTerminal(ctx, &domain.JobRun{
		ID: step.JobRunID, JobID: s.jobID, ProjectID: s.project, WorkflowStepRunID: step.ID,
		Status: status, Result: result,
	})
}

func (s *timerStack) jobRuns(t *testing.T, stepRunID string) int {
	t.Helper()
	var n int
	require.NoError(t, s.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM runs WHERE workflow_step_run_id = $1`, stepRunID).Scan(&n))
	return n
}

func jobStep(ref string, dependsOn ...string) domain.WorkflowStep {
	return domain.WorkflowStep{StepRef: ref, StepType: domain.WorkflowStepTypeJob, DependsOn: dependsOn}
}

// refuseRunsOf makes every insert of a run of jobID fail until the returned
// function is called.
func (s *timerStack) refuseRunsOf(t *testing.T, jobID string) func() {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `
		CREATE FUNCTION test_refuse_run() RETURNS trigger LANGUAGE plpgsql AS $$
		BEGIN RAISE EXCEPTION 'run refused'; END $$`)
	require.NoError(t, err)
	_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_run BEFORE INSERT ON runs
		FOR EACH ROW WHEN (NEW.definition_id = '`+jobID+`') EXECUTE FUNCTION test_refuse_run()`)
	require.NoError(t, err)
	allow := func() {
		_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_run() CASCADE`)
		assert.NoError(t, err)
	}
	t.Cleanup(allow)
	return allow
}

func TestStepTransition(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-089 two parents that finish together start their dependent once", func(t *testing.T) {
		s := newTimerStack(t)
		for range 20 {
			run := s.run(t, jobStep("left"), jobStep("right"), jobStep("join", "left", "right"))
			left, right := s.step(t, run.ID, "left"), s.step(t, run.ID, "right")

			var wg conc.WaitGroup
			for _, parent := range []*domain.WorkflowStepRun{left, right} {
				wg.Go(func() { assert.NoError(t, s.endStep(ctx, parent, domain.RunStateCompleted, nil)) })
			}
			start := time.Now()
			wg.Wait()
			assert.Less(t, time.Since(start), 5*time.Second, "neither parent waits out a lease")

			join := s.step(t, run.ID, "join")
			assert.Equal(t, domain.StepRunning, join.Status)
			assert.Equal(t, 2, join.DepsCompleted)
			assert.Equal(t, 1, s.jobRuns(t, join.ID))
		}
	})

	t.Run("PIPE-088 a dependent gets the outputs of the parents that finished before", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("left"), jobStep("right"), jobStep("join", "left", "right"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "left"), domain.RunStateCompleted, json.RawMessage(`{"n":1}`)))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "right"), domain.RunStateCompleted, json.RawMessage(`{"n":2}`)))

		var payload []byte
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT payload FROM runs WHERE id = $1`, s.step(t, run.ID, "join").JobRunID).Scan(&payload))
		assert.JSONEq(t, `{"parent_outputs":{"left":{"n":1},"right":{"n":2}}}`, string(payload))
	})

	t.Run("PIPE-194 a dependent that cannot start leaves its parent unfinished", func(t *testing.T) {
		s := newTimerStack(t)
		blocked := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID
		run := s.run(t, jobStep("first"),
			domain.WorkflowStep{StepRef: "next", JobID: blocked, DependsOn: []string{"first"}})
		first := s.step(t, run.ID, "first")

		allow := s.refuseRunsOf(t, blocked)
		require.Error(t, s.endStep(ctx, first, domain.RunStateCompleted, nil))

		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "first").Status, "the completion rolled back")
		next := s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepWaiting, next.Status)
		assert.Zero(t, next.DepsCompleted)

		allow()
		require.NoError(t, s.endStep(ctx, first, domain.RunStateCompleted, nil))
		next = s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepRunning, next.Status)
		assert.Equal(t, 1, s.jobRuns(t, next.ID))
	})

	t.Run("PIPE-194 a repeated report counts the parent once", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("left"), jobStep("right"), jobStep("join", "left", "right"))
		left := s.step(t, run.ID, "left")
		require.NoError(t, s.endStep(ctx, left, domain.RunStateCompleted, nil))
		require.NoError(t, s.endStep(ctx, left, domain.RunStateCompleted, nil))
		s.callback.OnStepCompleted(ctx, run.ID, left.ID)
		require.NoError(t, s.callback.ReconcileWorkflowRun(ctx, run.ID))

		join := s.step(t, run.ID, "join")
		assert.Equal(t, domain.StepWaiting, join.Status)
		assert.Equal(t, 1, join.DepsCompleted)
	})

	t.Run("PIPE-086 a failed parent under continue and a completed parent both count", func(t *testing.T) {
		s := newTimerStack(t)
		flaky := jobStep("flaky")
		flaky.OnFailure = domain.Continue
		run := s.run(t, flaky, jobStep("solid"), jobStep("join", "flaky", "solid"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "flaky"), domain.RunStateFailed, nil))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "solid"), domain.RunStateCompleted, nil))

		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "join").Status)
	})

	t.Run("PIPE-041 a step skipped by its condition counts for its dependents at once", func(t *testing.T) {
		s := newTimerStack(t)
		never := jobStep("never", "first")
		never.Condition = json.RawMessage(`{"type":"step_status","step_ref":"first","status":"failed"}`)
		run := s.run(t, jobStep("first"), never, jobStep("after", "never"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted, nil))

		assert.Equal(t, domain.StepSkipped, s.step(t, run.ID, "never").Status)
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "after").Status)
	})

	t.Run("PIPE-076 a step held back by max_parallel_steps starts when a slot frees", func(t *testing.T) {
		s := newTimerStack(t)
		s.maxParallel = 1
		run := s.run(t, jobStep("a"), jobStep("b"))
		a, b := s.step(t, run.ID, "a"), s.step(t, run.ID, "b")
		if a.Status != domain.StepRunning {
			a, b = b, a
		}
		require.Equal(t, domain.StepRunning, a.Status)
		require.Equal(t, domain.StepWaiting, b.Status)

		require.NoError(t, s.endStep(ctx, a, domain.RunStateCompleted, nil))
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, b.StepRef).Status)
	})

	t.Run("PIPE-087 the run closes when its last step finishes", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("last", "first"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "last"), domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("PIPE-083 a failure that fails the run cancels what is left", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, jobStep("first"), jobStep("next", "first"))
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "first"), domain.RunStateFailed, nil))
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		assert.Equal(t, domain.StepCanceled, s.step(t, run.ID, "next").Status)
	})
}
