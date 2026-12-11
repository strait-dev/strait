//go:build integration

package workflow_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

func (s *timerStack) waitForLockWaiter(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		var waiting bool
		err := s.db.Pool.QueryRow(context.Background(), `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
		return err == nil && waiting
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
			s.waitForLockWaiter(t)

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
