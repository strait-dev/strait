//go:build integration

package workflow_test

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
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

// refuseStep makes the database refuse the completion of every step c005.
func (s *timerStack) refuseStep(t *testing.T) {
	t.Helper()
	ctx := context.Background()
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

		s.refuseStep(t)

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

// endWithin ends a step and returns how long that took, or limit when the end is
// still waiting then.
func (s *timerStack) endWithin(wg *conc.WaitGroup, ctx context.Context, step *domain.WorkflowStepRun, limit time.Duration) (time.Duration, error) {
	started, done := time.Now(), make(chan error, 1)
	wg.Go(func() { done <- s.endStep(ctx, step, domain.RunStateCompleted, nil) })
	select {
	case err := <-done:
		return time.Since(started), err
	case <-time.After(limit):
		return limit, nil
	}
}

func TestHandoffGroupDoesNotHoldOthers(t *testing.T) {
	ctx := context.Background()
	const limit = 3 * time.Second

	t.Run("PIPE-251 a blocked run holds back no step end of another project", func(t *testing.T) {
		s := newTimerStack(t)
		s.callback.WithHandoffGroups()
		blocked := s.run(t, jobStep("a"))
		other := *s
		other.project = testutil.ID("timers-other")
		require.NoError(t, s.queries.CreateProject(ctx, &domain.Project{ID: other.project, OrgID: testutil.ID("timers-org"), Name: "other"}))
		other.jobID = testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &other.project}).ID
		free := other.run(t, jobStep("a"))

		var wg conc.WaitGroup
		defer wg.Wait()
		defer s.holdRun(t, blocked.ID)()
		_, _ = s.endWithin(&wg, ctx, s.step(t, blocked.ID, "a"), 200*time.Millisecond)
		took, err := other.endWithin(&wg, ctx, other.step(t, free.ID, "a"), limit)

		t.Logf("the end in the other project took %s", took)
		require.NoError(t, err)
		assert.Less(t, took, 200*time.Millisecond)
		assert.Equal(t, domain.WfStatusCompleted, other.status(t, free.ID))
	})

	t.Run("PIPE-251 a blocked run holds back another run of its project for a moment only", func(t *testing.T) {
		s := newTimerStack(t)
		s.callback.WithHandoffGroups()
		blocked, free := s.run(t, jobStep("a")), s.run(t, jobStep("a"))

		var wg conc.WaitGroup
		defer wg.Wait()
		defer s.holdRun(t, blocked.ID)()
		_, _ = s.endWithin(&wg, ctx, s.step(t, blocked.ID, "a"), 200*time.Millisecond)
		took, err := s.endWithin(&wg, ctx, s.step(t, free.ID, "a"), limit)

		t.Logf("the end of the other run took %s", took)
		require.NoError(t, err)
		assert.Less(t, took, time.Second)
		assert.Equal(t, domain.WfStatusCompleted, s.status(t, free.ID))
	})

	t.Run("PIPE-251 a caller that gives up stops waiting and its step end is tried again", func(t *testing.T) {
		s := newTimerStack(t)
		s.callback.WithHandoffGroups()
		run := s.run(t, jobStep("a"), jobStep("b"), jobStep("c"))

		var wg conc.WaitGroup
		defer wg.Wait()
		release := s.holdRun(t, run.ID)
		defer release()
		_, _ = s.endWithin(&wg, ctx, s.step(t, run.ID, "a"), 100*time.Millisecond)
		short, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
		took, err := s.endWithin(&wg, short, s.step(t, run.ID, "b"), limit)

		t.Logf("the caller that gave up returned after %s", took)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		assert.Less(t, took, time.Second)
		assert.Len(t, s.timers(t)[store.TimerStepAdvance], 1, "the step end is tried again")

		release()
		require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "c"), domain.RunStateCompleted, nil), "the queue moves on")
		wg.Wait()
		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "a").Status)
	})
}

// A reaper pass hands over every run it ended in one call.
func TestRunsEndedByOnePass(t *testing.T) {
	ctx := context.Background()
	const width, workflows = 30, 2

	ended := func(t *testing.T, s *timerStack) (runs []*domain.JobRun, workflowRuns []string) {
		t.Helper()
		for range workflows {
			run := s.run(t, fanIn(width)...)
			workflowRuns = append(workflowRuns, run.ID)
			require.NoError(t, s.endStep(ctx, s.step(t, run.ID, "root"), domain.RunStateCompleted, nil))
			for i := range width {
				step := s.step(t, run.ID, fmt.Sprintf("c%03d", i))
				runs = append(runs, &domain.JobRun{
					ID: step.JobRunID, JobID: s.jobID, ProjectID: s.project,
					WorkflowStepRunID: step.ID, Status: domain.RunStateCompleted,
				})
			}
		}
		return runs, workflowRuns
	}

	t.Run("PIPE-253 the steps of the runs one pass ended are recorded together", func(t *testing.T) {
		s := newTimerStack(t)
		counter := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		runs, workflowRuns := ended(t, s)
		queries := store.New(pool)
		_, callback := newWorkflowStack(queries, queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{}), slog.New(slog.DiscardHandler))

		started := time.Now()
		require.NoError(t, callback.WithHandoffGroups().OnJobRunsTerminal(counter.Scope(ctx), runs))

		t.Logf("%d ended runs: %d commits, %d round trips, %s", len(runs), counter.Commits(), counter.Count(), time.Since(started))
		assert.LessOrEqual(t, counter.Commits(), int64(4))
		for _, id := range workflowRuns {
			join := s.step(t, id, "join")
			assert.Equal(t, domain.StepRunning, join.Status)
			assert.Equal(t, width, join.DepsCompleted, "every end counted once")
			assert.Equal(t, 1, s.jobRuns(t, join.ID), "the join starts once")
		}
	})

	t.Run("PIPE-253 a step the database refuses fails alone", func(t *testing.T) {
		s := newTimerStack(t)
		runs, workflowRuns := ended(t, s)
		s.refuseStep(t)

		err := s.callback.OnJobRunsTerminal(ctx, runs)

		require.ErrorContains(t, err, "step refused")
		for _, id := range workflowRuns {
			assert.Equal(t, width-1, s.step(t, id, "join").DepsCompleted)
			assert.Equal(t, domain.StepRunning, s.step(t, id, "c005").Status)
			assert.Equal(t, domain.StepCompleted, s.step(t, id, "c029").Status)
		}
		assert.Len(t, s.timers(t)[store.TimerStepAdvance], workflows, "each refused step is tried again")
	})
}
