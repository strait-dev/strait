//go:build integration

package workflow_test

import (
	"context"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// parentAndChild is a pipeline run whose step "sub" waits for a child run with
// the running job step "work".
func (s *timerStack) parentAndChild(t *testing.T) (parent, child *domain.WorkflowRun) {
	t.Helper()
	inner := s.run(t, jobStep("work"))
	parent = s.run(t, domain.WorkflowStep{
		StepRef: "sub", StepType: domain.WorkflowStepTypeSubWorkflow, SubWorkflowID: inner.WorkflowID,
	})
	return parent, s.childOf(t, parent.ID)
}

func (s *timerStack) childOf(t *testing.T, workflowRunID string) *domain.WorkflowRun {
	t.Helper()
	ctx := context.Background()
	var id string
	require.NoError(t, s.db.Pool.QueryRow(ctx,
		`SELECT id::text FROM workflow_runs WHERE parent_workflow_run_id = $1`, workflowRunID).Scan(&id))
	run, err := s.queries.GetWorkflowRun(ctx, id)
	require.NoError(t, err)
	return run
}

// cancelRuns is the cancel route's end of the runs.
func (s *timerStack) cancelRuns(ctx context.Context, ids ...string) ([]string, error) {
	scope, err := store.NewProjectScope(s.project)
	if err != nil {
		return nil, err
	}
	return s.callback.EndRuns(ctx, scope, ids, domain.WorkflowRunEnd{
		Status: domain.WfStatusCanceled, Error: "canceled by user", Reason: "workflow canceled by user",
	})
}

func (s *timerStack) waitForLockWaiters(t *testing.T, n int) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting int
		err := s.db.Pool.QueryRow(context.Background(), `SELECT count(*) FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting)
		return err == nil && waiting >= n
	}, 5*time.Second, 5*time.Millisecond)
}

func TestEndRunsLockOrder(t *testing.T) {
	ctx := context.Background()

	for _, request := range []struct {
		name string
		ids  func(parent, child string) []string
	}{
		{name: "both runs", ids: func(parent, child string) []string { return []string{parent, child} }},
		{name: "the child alone", ids: func(_, child string) []string { return []string{child} }},
	} {
		t.Run("PIPE-230 a cancel takes a child run before its parent, as a finishing child does: "+request.name, func(t *testing.T) {
			s := newTimerStack(t)
			parent, child := s.parentAndChild(t)
			finishing, err := s.db.Pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = finishing.Rollback(ctx) }()
			_, err = finishing.Exec(ctx, `SELECT 1 FROM workflow_runs WHERE id = $1 FOR NO KEY UPDATE`, child.ID)
			require.NoError(t, err)

			var wg conc.WaitGroup
			var canceled []string
			wg.Go(func() {
				ids, err := s.cancelRuns(ctx, request.ids(parent.ID, child.ID)...)
				assert.NoError(t, err)
				canceled = ids
			})
			s.waitForLockWaiters(t, 1)

			// The child's own end takes the parent next. A cancel that held it
			// already would deadlock with the end.
			_, err = finishing.Exec(ctx, `SELECT 1 FROM workflow_runs WHERE id = $1 FOR NO KEY UPDATE NOWAIT`, parent.ID)
			assert.NoError(t, err)
			require.NoError(t, finishing.Rollback(ctx))
			wg.Wait()

			assert.ElementsMatch(t, request.ids(parent.ID, child.ID), canceled)
		})
	}

	t.Run("PIPE-230 cancels and completions of a child run at once all succeed", func(t *testing.T) {
		s := newTimerStack(t)
		for range 25 {
			parent, child := s.parentAndChild(t)
			work := s.step(t, child.ID, "work")

			var wg conc.WaitGroup
			wg.Go(func() { assert.NoError(t, s.endStep(ctx, work, domain.RunStateCompleted, nil)) })
			wg.Go(func() {
				_, err := s.cancelRuns(ctx, parent.ID, child.ID)
				assert.NoError(t, err)
			})
			wg.Wait()

			// Whichever came first, both runs ended and agree.
			parentStatus, childStatus := s.status(t, parent.ID), s.status(t, child.ID)
			assert.True(t, parentStatus.IsTerminal(), parentStatus)
			assert.True(t, childStatus.IsTerminal(), childStatus)
			assert.True(t, s.step(t, parent.ID, "sub").Status.IsTerminal())
		}
	})
}

// assertCanceled checks that a pipeline run ended canceled with everything it
// had open: its step "work", that step's job run and its sleep "wait".
func (s *timerStack) assertCanceled(t *testing.T, workflowRunID string) {
	t.Helper()
	assert.Equal(t, domain.WfStatusCanceled, s.status(t, workflowRunID))
	work := s.step(t, workflowRunID, "work")
	assert.Equal(t, domain.StepCanceled, work.Status)
	assert.Equal(t, domain.RunStateCanceled, s.runState(t, work.JobRunID))
	assert.Equal(t, domain.StepCanceled, s.step(t, workflowRunID, "wait").Status)
	var waiting int
	require.NoError(t, s.db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM event_triggers WHERE workflow_run_id = $1 AND status = 'waiting'`, workflowRunID).Scan(&waiting))
	assert.Zero(t, waiting)
}

// family is a pipeline run, the child run its step "sub" waits for and the
// grandchild the child's step "sub" waits for. The two below it have a running
// job step and a sleep.
func (s *timerStack) family(t *testing.T) (parent, child, grandchild string) {
	t.Helper()
	sub := func(of *domain.WorkflowRun) domain.WorkflowStep {
		return domain.WorkflowStep{StepRef: "sub", StepType: domain.WorkflowStepTypeSubWorkflow, SubWorkflowID: of.WorkflowID}
	}
	wait := domain.WorkflowStep{StepRef: "wait", StepType: domain.WorkflowStepTypeSleep, SleepDurationSecs: 3600}
	inner := s.run(t, jobStep("work"), wait)
	middle := s.run(t, jobStep("work"), wait, sub(inner))
	parent = s.run(t, sub(middle)).ID
	child = s.childOf(t, parent).ID
	return parent, child, s.childOf(t, child).ID
}

func TestEndRunsEndsChildPipelineRuns(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-148 PIPE-231 a cancel of a parent run cancels the child runs below it", func(t *testing.T) {
		s := newTimerStack(t)
		parent, child, grandchild := s.family(t)

		canceled, err := s.cancelRuns(ctx, parent)

		require.NoError(t, err)
		assert.Equal(t, []string{parent}, canceled, "the answer names the runs asked for")
		assert.Equal(t, domain.WfStatusCanceled, s.status(t, parent))
		assert.Equal(t, domain.StepCanceled, s.step(t, parent, "sub").Status)
		s.assertCanceled(t, child)
		s.assertCanceled(t, grandchild)
	})

	t.Run("PIPE-231 a cancel of a child run leaves the runs above it to their failure policy", func(t *testing.T) {
		s := newTimerStack(t)
		parent, child, grandchild := s.family(t)

		_, err := s.cancelRuns(ctx, child)

		require.NoError(t, err)
		s.assertCanceled(t, child)
		s.assertCanceled(t, grandchild)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, parent))
		assert.Equal(t, domain.StepFailed, s.step(t, parent, "sub").Status)
	})

	t.Run("PIPE-232 a run past its timeout cancels the child runs below it", func(t *testing.T) {
		s := newTimerStack(t)
		parent, child, grandchild := s.family(t)
		_, err := s.db.Pool.Exec(ctx, `INSERT INTO timers (kind, subject_id, project_id, fire_at)
			VALUES ('workflow_timeout', $1, $2, now() - interval '1 second')`, parent, s.project)
		require.NoError(t, err)

		s.fire(t, store.TimerWorkflowTimeout)

		assert.Equal(t, domain.WfStatusTimedOut, s.status(t, parent))
		s.assertCanceled(t, child)
		s.assertCanceled(t, grandchild)
	})

	t.Run("PIPE-233 a child run started while the cancel waits for its parent is canceled too", func(t *testing.T) {
		s := newTimerStack(t)
		inner := s.run(t, jobStep("work"))
		parent := s.run(t, jobStep("first"), domain.WorkflowStep{
			StepRef: "sub", StepType: domain.WorkflowStepTypeSubWorkflow, SubWorkflowID: inner.WorkflowID,
			DependsOn: []string{"first"},
		})
		// The end of "first" queues on the parent, ahead of the cancel, and starts
		// the child while the cancel waits.
		first := s.step(t, parent.ID, "first")
		release := s.holdRun(t, parent.ID)
		var wg conc.WaitGroup
		wg.Go(func() { assert.NoError(t, s.endStep(ctx, first, domain.RunStateCompleted, nil)) })
		s.waitForLockWaiters(t, 1)
		wg.Go(func() {
			_, err := s.cancelRuns(ctx, parent.ID)
			assert.NoError(t, err)
		})
		s.waitForLockWaiters(t, 2)
		release()
		wg.Wait()

		assert.Equal(t, domain.WfStatusCanceled, s.status(t, parent.ID))
		assert.Equal(t, domain.WfStatusCanceled, s.status(t, s.childOf(t, parent.ID).ID))
	})
}
