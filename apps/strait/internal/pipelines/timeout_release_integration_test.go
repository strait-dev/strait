//go:build integration

package pipelines_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/workflows"
)

// A timeout that cancels runs releases the runs that wait for any end of their jobs, as a cancel does.
func TestRUNS492_ATimeoutReleasesWhatWaitsForTheRunsItCanceled(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name string
		kind store.TimerKind
		hold func(t *testing.T, s *timerStack, run *domain.JobRun)
	}{
		{"the timeout of a run", store.TimerRunDeadline, func(t *testing.T, s *timerStack, run *domain.JobRun) {
			t.Helper()
			_, err := s.db.Pool.Exec(ctx,
				`INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('run_deadline', $1, $2, now())`, run.ID, s.project)
			require.NoError(t, err)
		}},
		{"the timeout of a wait", store.TimerEventTimeout, func(t *testing.T, s *timerStack, run *domain.JobRun) {
			t.Helper()
			s.jobWait(t, run, "never")
		}},
	} {
		t.Run("RUNS-492 "+tc.name, func(t *testing.T) {
			s := newTimerStack(t)
			below := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
			run := s.runningJob(t)
			child := s.spawned(t, below, run.ID, domain.RunStateQueued)
			released, held := s.waitingOn(t, below.ID, "any"), s.waitingOn(t, below.ID, "completed")
			tc.hold(t, s, run)

			require.Equal(t, 1, s.fire(t, tc.kind))

			require.Equal(t, domain.RunStateCanceled, s.runState(t, child))
			assert.Equal(t, domain.RunStateQueued, s.runState(t, released.ID))
			assert.Equal(t, domain.RunStateWaiting, s.runState(t, held.ID))
		})
	}
}

// The cancel of the children of a workflow run that stopped waiting releases what waits for the child and for the
// runs below it, through the driver that fires its timer.
func TestWFL267_TheCancelOfChildrenReleasesWhatWaitsForThem(t *testing.T) {
	ctx := context.Background()
	s := newTimerStack(t)
	newJob := func() *domain.Job {
		return testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project})
	}
	invoked, below := newJob(), newJob()
	parent := s.runningJob(t).ID
	queued := domain.RunStateQueued
	child := testutil.MustCreateRun(t, ctx, s.queries, invoked, &testutil.RunOpts{Status: &queued}).ID
	grandchild := s.spawned(t, below, child, domain.RunStateQueued)
	_, err := s.db.Pool.Exec(ctx, `
		INSERT INTO workflow_run_waits (run_id, project_id, step_key, kind, state, closed_at, child_run_id)
		VALUES ($1, $2, uuidv7(), 'invoke', 'canceled', now(), $3)`, parent, s.project, child)
	require.NoError(t, err)
	_, err = s.db.Pool.Exec(ctx, `INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ($1, $2, $3, now())`,
		string(store.TimerWorkflowCancelChildren), parent, s.project)
	require.NoError(t, err)
	waits := []*domain.JobRun{s.waitingOn(t, invoked.ID, "any"), s.waitingOn(t, below.ID, "any")}

	driver := pipelines.NewTimerDriver(s.queries, s.callback, "", nil, workflows.NewChildCancels(s.queries, nil))
	_, err = driver.FireDue(ctx)
	require.NoError(t, err)

	require.Equal(t, domain.RunStateCanceled, s.runState(t, child))
	require.Equal(t, domain.RunStateCanceled, s.runState(t, grandchild))
	for _, run := range waits {
		assert.Eventually(t, func() bool { return s.runState(t, run.ID) == domain.RunStateQueued }, time.Second, 10*time.Millisecond)
	}
}
