//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCancelOfAnIdleRun(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	idleRun := func(t *testing.T, state domain.RunStateName) *domain.JobRun {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-cancel-"+string(state)))
		run := baseRun(job, newID())
		switch state {
		case domain.RunStateScheduled:
			run.Status = domain.RunStateScheduled
			scheduledAt := time.Now().Add(time.Hour)
			run.ScheduledAt = &scheduledAt
		case domain.RunStateQueued:
			run.Status = domain.RunStateQueued
		default:
			run.Status = domain.RunStateRunning
		}
		require.NoError(t, q.CreateRun(ctx, run))
		if run.Status != state {
			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, domain.RunStateRunning, state, nil))
		}
		_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET next_retry_at = now() + interval '1 hour' WHERE id = $1`, run.ID)
		require.NoError(t, err)
		require.NoError(t, q.CreateEventTrigger(ctx, &domain.EventTrigger{
			ID:          newID(),
			EventKey:    "wait-" + run.ID,
			ProjectID:   run.ProjectID,
			SourceType:  "job_run",
			JobRunID:    run.ID,
			Status:      "waiting",
			TimeoutSecs: 3600,
			RequestedAt: time.Now(),
			ExpiresAt:   time.Now().Add(time.Hour),
		}))
		return run
	}

	assertCanceled := func(t *testing.T, run *domain.JobRun) {
		t.Helper()
		got, err := q.GetRun(ctx, run.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, got.Status)
		assert.Nil(t, got.NextRetryAt, "the wake timer is removed")

		trigger, err := q.GetEventTriggerByJobRunID(ctx, run.ID)
		require.NoError(t, err)
		require.NotNil(t, trigger)
		assert.Equal(t, "canceled", trigger.Status, "the wait is removed")

		var events, openAttempts int
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT (SELECT count(*) FROM event_outbox
			         WHERE aggregate_type = 'run' AND aggregate_id = $1 AND payload->>'state' = 'canceled'),
			        (SELECT count(*) FROM run_attempts WHERE run_id = $1::uuid AND outcome IS NULL)`,
			run.ID).Scan(&events, &openAttempts))
		assert.Equal(t, 1, events, "one outbox row")
		assert.Zero(t, openAttempts, "no attempt is open")
	}

	rows := []struct {
		id    string
		state domain.RunStateName
	}{
		{"RUNS-148", domain.RunStateScheduled},
		{"RUNS-149", domain.RunStateQueued},
		{"RUNS-150", domain.RunStateWaiting},
		{"RUNS-151", domain.RunStatePaused},
	}
	for _, row := range rows {
		t.Run(row.id+" cancel of a "+string(row.state)+" run", func(t *testing.T) {
			run := idleRun(t, row.state)

			require.NoError(t, q.UpdateRunStatus(ctx, run.ID, row.state, domain.RunStateCanceled, nil))

			assertCanceled(t, run)
		})

		t.Run(row.id+" bulk cancel of a "+string(row.state)+" run", func(t *testing.T) {
			run := idleRun(t, row.state)

			results, err := q.BulkCancelRuns(ctx, []string{run.ID}, time.Now(), "stop")
			require.NoError(t, err)
			require.Len(t, results, 1)

			assertCanceled(t, run)
		})
	}
}

func TestListCanceledRunIDs(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-canceled-ids"))
	kept := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, kept))
	canceled := baseRun(job, newID())
	require.NoError(t, q.CreateRun(ctx, canceled))
	require.NoError(t, q.UpdateRunStatus(ctx, canceled.ID, domain.RunStateQueued, domain.RunStateCanceled, nil))

	ids, err := q.ListCanceledRunIDs(ctx, store.NewSystemScope("test"), []string{kept.ID, canceled.ID})
	require.NoError(t, err)
	assert.Equal(t, []string{canceled.ID}, ids)

	_, err = q.ListCanceledRunIDs(ctx, store.SystemScope{}, []string{canceled.ID})
	require.ErrorIs(t, err, store.ErrMissingScope)
}
