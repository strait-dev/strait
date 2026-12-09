//go:build integration

package workflow_test

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fanIn defines a root, width children of it and a join that needs every child.
func fanIn(width int) []domain.WorkflowStep {
	steps := []domain.WorkflowStep{jobStep("root")}
	children := make([]string, width)
	for i := range children {
		children[i] = fmt.Sprintf("c%03d", i)
		steps = append(steps, jobStep(children[i], "root"))
	}
	return append(steps, jobStep("join", children...))
}

// holdRun blocks every transition of a workflow run until the returned function
// is called, so that the step ends that arrive meanwhile queue behind it.
func (s *timerStack) holdRun(t *testing.T, workflowRunID string) (release func()) {
	t.Helper()
	ctx := context.Background()
	tx, err := s.db.Pool.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `SELECT 1 FROM workflow_runs WHERE id = $1 FOR UPDATE`, workflowRunID)
	require.NoError(t, err)
	var once atomic.Bool
	release = func() {
		if once.CompareAndSwap(false, true) {
			require.NoError(t, tx.Commit(ctx))
		}
	}
	t.Cleanup(release)
	return release
}

func TestHandoffGroup(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-196 step ends that queue behind one another are recorded together and the join starts once", func(t *testing.T) {
		s := newTimerStack(t)
		s.callback.WithHandoffGroups()
		const width = 40
		run := s.run(t, fanIn(width)...)
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "root"), domain.RunStateCompleted, nil))

		children := make([]*domain.WorkflowStepRun, width)
		for i := range children {
			children[i] = s.step(t, run.ID, fmt.Sprintf("c%03d", i))
			require.Equal(t, domain.StepRunning, children[i].Status)
		}
		release := s.holdRun(t, run.ID)
		var wg conc.WaitGroup
		for _, child := range children {
			wg.Go(func() { assert.NoError(t, s.endStep(ctx, child, domain.RunStateCompleted, nil)) })
		}
		time.Sleep(300 * time.Millisecond)
		recording := time.Now()
		release()
		wg.Wait()
		t.Logf("recorded %d ends in %s", width, time.Since(recording))

		join := s.step(t, run.ID, "join")
		assert.Equal(t, domain.StepRunning, join.Status)
		assert.Equal(t, width, join.DepsCompleted, "every end counted toward the join once")
		assert.Equal(t, 1, s.jobRuns(t, join.ID), "the join starts once")
		for _, child := range children {
			assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, child.StepRef).Status)
		}
		require.NoError(t, s.endStep(ctx, join, domain.RunStateCompleted, nil))
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
	})

	t.Run("PIPE-196 a group that cannot be recorded is recorded one end at a time and only the failing end fails", func(t *testing.T) {
		s := newTimerStack(t)
		s.callback.WithHandoffGroups()
		const width = 12
		run := s.run(t, fanIn(width)...)
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "root"), domain.RunStateCompleted, nil))

		_, err := s.db.Pool.Exec(ctx, `
			CREATE FUNCTION test_refuse_step() RETURNS trigger LANGUAGE plpgsql AS $$
			BEGIN RAISE EXCEPTION 'step refused'; END $$`)
		require.NoError(t, err)
		_, err = s.db.Pool.Exec(ctx, `CREATE TRIGGER test_refuse_step BEFORE UPDATE ON workflow_step_runs
			FOR EACH ROW WHEN (NEW.step_ref = 'c005' AND NEW.status = 'completed') EXECUTE FUNCTION test_refuse_step()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := s.db.Pool.Exec(context.Background(), `DROP FUNCTION IF EXISTS test_refuse_step() CASCADE`)
			assert.NoError(t, err)
		})

		release := s.holdRun(t, run.ID)
		var wg conc.WaitGroup
		failed := make([]error, width)
		for i := range width {
			child := s.step(t, run.ID, fmt.Sprintf("c%03d", i))
			wg.Go(func() { failed[i] = s.endStep(ctx, child, domain.RunStateCompleted, nil) })
		}
		time.Sleep(300 * time.Millisecond)
		release()
		wg.Wait()

		for i, err := range failed {
			if i == 5 {
				require.Error(t, err, "the refused end reports its failure to its own caller")
				continue
			}
			require.NoError(t, err, "child %d", i)
			assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, fmt.Sprintf("c%03d", i)).Status)
		}
		assert.Equal(t, domain.StepRunning, s.step(t, run.ID, "c005").Status, "the refused end changed nothing")
		join := s.step(t, run.ID, "join")
		assert.NotEqual(t, domain.StepRunning, join.Status, "the join waits for the refused end")
		assert.Equal(t, width-1, join.DepsCompleted)
	})
}
