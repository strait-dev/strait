//go:build integration

package store_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func listedRunIDs(runs []domain.JobRun) []string {
	return lo.Map(runs, func(run domain.JobRun, _ int) string { return run.ID })
}

func TestAttemptTimeoutIsStoredOnTheRun(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-131 the run keeps its attempt timeout and the job version keeps its own", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-attempt-timeout"))
		own := baseRun(job, newID())
		own.TimeoutSecsOverride = job.TimeoutSecs - 7
		require.NoError(t, q.CreateRun(ctx, own))
		plain := baseRun(job, newID())
		require.NoError(t, q.CreateRun(ctx, plain))

		got, err := q.GetRun(ctx, own.ID)
		require.NoError(t, err)
		assert.Equal(t, job.TimeoutSecs-7, got.TimeoutSecsOverride)

		got, err = q.GetRun(ctx, plain.ID)
		require.NoError(t, err)
		assert.Zero(t, got.TimeoutSecsOverride)

		var versionSecs int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT timeout_secs FROM job_versions WHERE job_id = $1 AND version = $2`,
			job.ID, got.JobVersion).Scan(&versionSecs))
		assert.Equal(t, job.TimeoutSecs, versionSecs)
	})

	t.Run("RUNS-131 a canary that picks a version with a shorter timeout holds the run to it", func(t *testing.T) {
		mustClean(t, ctx)
		project := testutil.ID("project-attempt-timeout-canary")
		job := mustCreateJob(t, ctx, q, project)
		short := job.TimeoutSecs
		job.TimeoutSecs = 2 * short
		require.NoError(t, q.UpdateJob(ctx, scopedProject(project), job))
		require.NoError(t, q.CreateJobCanary(ctx, scopedProject(project), &domain.CanaryDeployment{
			JobID: job.ID, SourceVersion: 1, TargetVersion: 2, TrafficPct: 0,
		}))
		run := baseRun(job, newID())
		run.JobVersion, run.JobVersionID = 0, ""
		run.TimeoutSecsOverride = short + 1
		require.NoError(t, q.CreateRun(ctx, run))

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, 1, got.JobVersion)
		assert.Equal(t, short, got.TimeoutSecsOverride)
	})

	t.Run("RUNS-131 a pipeline's run keeps the longer timeout of its step", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-attempt-timeout-step"))
		run := baseRun(job, newID())
		run.TriggeredBy = domain.TriggerPipeline
		run.TimeoutSecsOverride = job.TimeoutSecs + 7
		require.NoError(t, q.CreateRun(ctx, run))

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, job.TimeoutSecs+7, got.TimeoutSecsOverride)
	})
}

func TestRunTimeoutIsStoredOnTheRun(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	for name, tc := range map[string]struct {
		jobSecs  int
		override int
		want     time.Duration
	}{
		"RUNS-132 a job without a run timeout gives none": {},
		"RUNS-132 one second":                             {jobSecs: 1, want: time.Second},
		"RUNS-127 the job's run timeout":                  {jobSecs: 600, want: 10 * time.Minute},
		"RUNS-132 the run's own run timeout wins":         {jobSecs: 600, override: 2592000, want: 30 * 24 * time.Hour},
	} {
		t.Run(name, func(t *testing.T) {
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, q, testutil.ID("project-run-timeout"))
			_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET run_timeout_secs = NULLIF($2, 0) WHERE id = $1`, job.ID, tc.jobSecs)
			require.NoError(t, err)
			run := baseRun(job, newID())
			run.RunTimeoutSecsOverride = tc.override
			require.NoError(t, q.CreateRun(ctx, run))

			got, err := q.GetRun(ctx, run.ID)
			require.NoError(t, err)
			if tc.want == 0 {
				assert.Nil(t, got.DeadlineAt)
				return
			}
			require.NotNil(t, got.DeadlineAt)
			assert.WithinDuration(t, got.CreatedAt.Add(tc.want), *got.DeadlineAt, time.Second)
		})
	}

	t.Run("RUNS-132 a delayed run counts its run timeout from the time it is due, also after a reschedule", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-run-timeout-delayed"))
		run := baseRun(job, newID())
		run.Status = domain.RunStateScheduled
		run.ScheduledAt = new(time.Now().Add(time.Hour))
		run.RunTimeoutSecsOverride = 60
		require.NoError(t, q.CreateRun(ctx, run))

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		require.NotNil(t, got.DeadlineAt)
		assert.WithinDuration(t, run.ScheduledAt.Add(time.Minute), *got.DeadlineAt, time.Second)

		later := time.Now().Add(3 * time.Hour)
		require.NoError(t, q.RescheduleRun(ctx, scopedProject(run.ProjectID), run.ID, later, nil))
		got, err = q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		require.NotNil(t, got.DeadlineAt)
		assert.WithinDuration(t, later.Add(time.Minute), *got.DeadlineAt, time.Second)
	})
}

func TestStartDeadlineAppliesToTheFirstStartOnly(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-start-deadline"))

	newRun := func(t *testing.T, state domain.RunStateName) *domain.JobRun {
		t.Helper()
		run := baseRun(job, newID())
		run.Status = state
		run.ExpiresAt = new(time.Now().Add(-time.Minute))
		require.NoError(t, q.CreateRun(ctx, run))
		return run
	}
	move := func(t *testing.T, id string, from, to domain.RunStateName, fields map[string]any) {
		t.Helper()
		require.NoError(t, q.UpdateRunStatus(ctx, id, from, to, fields))
	}

	neverStarted := newRun(t, domain.RunStateQueued)
	handedBack := newRun(t, domain.RunStateRunning)
	move(t, handedBack.ID, domain.RunStateRunning, domain.RunStateQueued, nil)
	retried := newRun(t, domain.RunStateRunning)
	move(t, retried.ID, domain.RunStateRunning, domain.RunStateQueued, map[string]any{"attempt": 2})
	resumed := newRun(t, domain.RunStateRunning)
	move(t, resumed.ID, domain.RunStateRunning, domain.RunStatePaused, nil)
	move(t, resumed.ID, domain.RunStatePaused, domain.RunStateQueued, nil)

	expired, err := q.ListExpiredRuns(ctx)
	require.NoError(t, err)
	ids := listedRunIDs(expired)

	t.Run("RUNS-058 a run never started is past its start deadline", func(t *testing.T) {
		assert.Contains(t, ids, neverStarted.ID)
	})
	t.Run("RUNS-058 a run handed back before any call has not started", func(t *testing.T) {
		assert.Contains(t, ids, handedBack.ID)
	})
	t.Run("RUNS-061 a retried run waiting past the start deadline is left to retry", func(t *testing.T) {
		assert.NotContains(t, ids, retried.ID)
		assert.NotContains(t, ids, resumed.ID)
	})
}

func TestRunsPastTheirRunTimeout(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-past-deadline"))

	newRun := func(t *testing.T, state domain.RunStateName, parent string) *domain.JobRun {
		t.Helper()
		run := baseRun(job, newID())
		run.Status = state
		run.ParentRunID = parent
		run.RunTimeoutSecsOverride = 3600
		require.NoError(t, q.CreateRun(ctx, run))
		return run
	}
	passDeadline := func(t *testing.T, id string) {
		t.Helper()
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET deadline_at = now() - interval '1 second' WHERE id = $1`, id)
		require.NoError(t, err)
	}

	t.Run("RUNS-233 every unfinished descendant is canceled, also under a finished child", func(t *testing.T) {
		parent := newRun(t, domain.RunStateRunning, "")
		child := newRun(t, domain.RunStateRunning, parent.ID)
		grandchild := newRun(t, domain.RunStateQueued, child.ID)
		require.NoError(t, q.UpdateRunStatus(ctx, child.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))

		canceled, err := q.CancelRunDescendants(ctx, parent.ID, time.Now(), "parent run timed out")
		require.NoError(t, err)
		assert.EqualValues(t, 1, canceled)

		got, err := q.GetRun(ctx, grandchild.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, got.Status)
		got, err = q.GetRun(ctx, child.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCompleted, got.Status)
	})

	t.Run("RUNS-129 RUNS-234 a child spawned after the parent deadline is refused", func(t *testing.T) {
		parent := newRun(t, domain.RunStateRunning, "")
		passDeadline(t, parent.ID)

		child := baseRun(job, newID())
		child.ParentRunID = parent.ID
		child.TriggeredBy = domain.TriggerSpawn
		require.ErrorIs(t, q.CreateRun(ctx, child), domain.ErrParentDeadlinePassed)
		_, err := q.GetRun(ctx, child.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})
}

func TestChildRunDeadline(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-child-deadline"))

	newRun := func(t *testing.T, timeoutSecs int, parentID string, trigger string) *domain.JobRun {
		t.Helper()
		run := baseRun(job, newID())
		run.RunTimeoutSecsOverride = timeoutSecs
		if parentID != "" {
			run.ParentRunID = parentID
			run.TriggeredBy = trigger
		}
		require.NoError(t, q.CreateRun(ctx, run))
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		return got
	}
	scope, err := store.NewProjectScope(job.ProjectID)
	require.NoError(t, err)
	parent := newRun(t, 600, "", "")
	require.NotNil(t, parent.DeadlineAt)

	t.Run("RUNS-230 a child with a later deadline gets its parent's", func(t *testing.T) {
		child := newRun(t, 3600, parent.ID, domain.TriggerSpawn)
		require.NotNil(t, child.DeadlineAt)
		assert.True(t, child.DeadlineAt.Equal(*parent.DeadlineAt))
	})
	t.Run("RUNS-230 a child without a run timeout gets its parent's deadline", func(t *testing.T) {
		child := newRun(t, 0, parent.ID, domain.TriggerSpawn)
		require.NotNil(t, child.DeadlineAt)
		assert.True(t, child.DeadlineAt.Equal(*parent.DeadlineAt))
	})
	t.Run("RUNS-231 a child keeps its own earlier deadline", func(t *testing.T) {
		child := newRun(t, 60, parent.ID, domain.TriggerSpawn)
		require.NotNil(t, child.DeadlineAt)
		assert.True(t, child.DeadlineAt.Before(*parent.DeadlineAt))
	})
	t.Run("a child of a parent without a deadline keeps its own", func(t *testing.T) {
		free := newRun(t, 0, "", "")
		require.Nil(t, free.DeadlineAt)
		assert.NotNil(t, newRun(t, 60, free.ID, domain.TriggerSpawn).DeadlineAt)
		assert.Nil(t, newRun(t, 0, free.ID, domain.TriggerSpawn).DeadlineAt)
	})
	t.Run("a run chained on the outcome of another is not part of its work", func(t *testing.T) {
		assert.Nil(t, newRun(t, 0, parent.ID, domain.TriggerJobCompletion).DeadlineAt)
	})
	t.Run("RUNS-230 a child that is rescheduled does not get past its parent's deadline", func(t *testing.T) {
		for name, timeoutSecs := range map[string]int{"inherited": 0, "its own": 500} {
			child := newRun(t, timeoutSecs, parent.ID, domain.TriggerSpawn)
			require.NoError(t, q.RescheduleRun(ctx, scope, child.ID, parent.DeadlineAt.Add(-time.Minute), nil), name)
			got, err := q.GetRun(ctx, child.ID)
			require.NoError(t, err)
			require.NotNil(t, got.DeadlineAt, name)
			assert.True(t, got.DeadlineAt.Equal(*parent.DeadlineAt), name)
		}
	})
}

func TestRecordLateRunResult(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	t.Run("RUNS-152 WRK-087 a canceled run keeps one late result and does not change", func(t *testing.T) {
		mustClean(t, ctx)
		projectID := testutil.ID("project-late-result")
		run := executingRun(t, ctx, q, projectID)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCanceled, nil))
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)
		other, err := store.NewProjectScope(testutil.ID("project-late-result-other"))
		require.NoError(t, err)
		late := json.RawMessage(`{"status":"completed"}`)

		kept, err := q.RecordLateRunResult(ctx, other, run.ID, run.Attempt, late)
		require.NoError(t, err)
		assert.False(t, kept, "another project cannot write it")
		kept, err = q.RecordLateRunResult(ctx, scope, run.ID, run.Attempt, late)
		require.NoError(t, err)
		assert.True(t, kept)
		kept, err = q.RecordLateRunResult(ctx, scope, run.ID, run.Attempt, late)
		require.NoError(t, err)
		assert.False(t, kept)

		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, got.Status)
	})

	t.Run("WRK-087 a completed run records no late result", func(t *testing.T) {
		mustClean(t, ctx)
		projectID := testutil.ID("project-late-result-completed")
		run := executingRun(t, ctx, q, projectID)
		require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, domain.RunStateCompleted, nil))
		scope, err := store.NewProjectScope(projectID)
		require.NoError(t, err)

		kept, err := q.RecordLateRunResult(ctx, scope, run.ID, run.Attempt, json.RawMessage(`{}`))
		require.NoError(t, err)
		assert.False(t, kept)
	})
}
