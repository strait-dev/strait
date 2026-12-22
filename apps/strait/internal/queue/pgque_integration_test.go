//go:build integration

package queue_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func mustPgQueQueue(t *testing.T) *queue.PgQueQueue {
	t.Helper()
	return queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "test-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 100,
	})
}

func assertCurrentGenerationActiveClaim(t *testing.T, ctx context.Context, runID string) {
	t.Helper()
	var slots, attempts int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM run_slots s WHERE s.run_id = r.id),
		       (SELECT count(*) FROM run_attempts a
		        WHERE a.run_id = r.id AND a.attempt_number = r.attempt
		          AND a.claim_generation = r.ready_generation AND a.outcome IS NULL)
		FROM runs r WHERE r.id = $1 AND r.state = 'running'`, runID).Scan(&slots, &attempts))
	require.Equal(t, 1, slots)
	require.Equal(t, 1, attempts)
}

func pgQueRunState(t *testing.T, ctx context.Context, runID string) (state domain.RunStateName, generation int64) {
	t.Helper()
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT state, ready_generation FROM runs WHERE id = $1`, runID).Scan(&state, &generation))
	return state, generation
}

func pgQueMoveEvents(t *testing.T, ctx context.Context, runIDs []string, from, to domain.RunStateName) int {
	t.Helper()
	var count int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT count(*) FROM run_events
		WHERE run_id = ANY($1::uuid[]) AND type = 'state_changed' AND data->>'from' = $2 AND data->>'to' = $3`,
		runIDs, from, to).Scan(&count))
	return count
}

func pgQueLimitJob(t *testing.T, ctx context.Context, jobID string, limit int) {
	t.Helper()
	_, err := testDB.Pool.Exec(ctx, `UPDATE jobs SET max_concurrency = $2 WHERE id = $1`, jobID, limit)
	require.NoError(t, err)
}

func pgQueSlots(t *testing.T, ctx context.Context, jobID string) int {
	t.Helper()
	var count int
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT count(*) FROM run_slots WHERE definition_id = $1`, jobID).Scan(&count))
	return count
}

func TestPgQue_ConstructsQueue(t *testing.T) {
	require.NotNil(t,

		mustPgQueQueue(t))
}

// A claim says on the timeline that it happened only when the run is in debug mode; the attempt it
// opens says so for every run.
func TestPgQueClaimWritesItsTimelineEventInDebugModeOnly(t *testing.T) {
	for _, tc := range []struct {
		name   string
		debug  bool
		events int
	}{
		{name: "RUNS-412 a claim writes no timeline row", events: 0},
		{name: "RUNS-412 a claim of a run in debug mode writes its event", debug: true, events: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			mustClean(t, ctx)
			job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-claim-timeline"))
			q := mustPgQueQueue(t)
			run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, DebugMode: tc.debug}
			require.NoError(t, q.Enqueue(ctx, run))
			require.NoError(t, q.ForceTick(ctx, "http"))

			claimed, err := q.DequeueN(ctx, 1)
			require.NoError(t, err)
			require.Len(t, claimed, 1)

			assertCurrentGenerationActiveClaim(t, ctx, run.ID)
			assert.Equal(t, tc.events, pgQueMoveEvents(t, ctx, []string{run.ID}, domain.RunStateQueued, domain.RunStateRunning))
			var counts int
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT count(*) FROM run_timeline_counts WHERE run_id = $1`, run.ID).Scan(&counts))
			assert.Equal(t, tc.events, counts)
		})
	}
}

func TestPgQue_EnqueueInTxRollbackLeavesNoClaimableEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-rollback"))
	q := mustPgQueQueue(t)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	if err := q.EnqueueInTx(ctx, tx, run); err != nil {
		_ = tx.Rollback(ctx)
		require.Failf(t, "test failure",

			"EnqueueInTx: %v", err)
	}
	require.NoError(t, tx.Rollback(ctx))

	claimed, err := q.DequeueN(ctx, 10)
	require.NoError(t, err)
	require.Empty(t, claimed)
}

func TestPgQue_EnqueueInTxWorkerRunOnFreshRouteIsClaimable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	projectID := testutil.ID("project-pgque-worker-tx-" + newID())
	queueName := "tx-worker-" + newID()
	job := mustCreateJob(t, ctx, st, projectID)
	markWorkerJobQueue(t, ctx, job, queueName)
	q := mustPgQueQueue(t)

	tx, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	// The transaction takes its id, then a later one commits. A queue created inside tx would
	// take its first tick with tx already counted as seen, and skip the ready event for good.
	_, err = tx.Exec(ctx, `SELECT pg_current_xact_id()`)
	require.NoError(t, err)
	_, err = testDB.Pool.Exec(ctx, `SELECT pg_current_xact_id()`)
	require.NoError(t, err)

	run := &domain.JobRun{
		ID:            newID(),
		JobID:         job.ID,
		ProjectID:     projectID,
		ExecutionMode: domain.ExecutionModeWorker,
		QueueName:     queueName,
	}
	if err := q.EnqueueInTx(ctx, tx, run); err != nil {
		_ = tx.Rollback(ctx)
		require.Failf(t, "test failure",

			"EnqueueInTx: %v", err)
	}
	require.NoError(t, tx.Commit(ctx))

	var claimed []domain.JobRun
	require.Eventually(t, func() bool {
		claimed, err = q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{{
			ProjectID: projectID,
			QueueName: queueName,
		}})
		return err == nil && len(claimed) == 1
	}, 5*time.Second, 25*time.Millisecond)
	require.NoError(t, err)
	require.Len(t, claimed,

		1)
	require.Equal(t, run.ID, claimed[0].ID)
	assertCurrentGenerationActiveClaim(t, ctx, run.ID)
}

func TestPgQue_EnqueueReadyRunRecordsEmitMarker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-ready-marker"))
	q := mustPgQueQueue(t)

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Status:    domain.RunStateQueued,
		Priority:  5,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))

	var markers int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT COUNT(*)
		FROM strait_pgque_ready_events emit
		JOIN runs s
		  ON s.id = emit.run_id
		 AND s.ready_generation = emit.ready_generation
		WHERE emit.run_id = $1`,

		run.ID).Scan(&markers))
	require.Equal(t, 1, markers)

	repaired, err := q.ReconcileReadyRuns(ctx, 10)
	require.NoError(t, err)
	require.EqualValues(t, 0, repaired)
}

func TestPgQue_ReconcileReadyRunsReemitsUnmarkedReadyRunOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-ready-repair"))
	q := mustPgQueQueue(t)

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Status:    domain.RunStateQueued,
		Priority:  11,
	}
	require.NoError(t, st.CreateRun(ctx,
		run))

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, claimed)

	repaired, err := q.ReconcileReadyRuns(ctx, 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, repaired)

	repairedAgain, err := q.ReconcileReadyRuns(ctx, 10)
	require.NoError(t, err)
	require.EqualValues(t, 0, repairedAgain)
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	claimed, err = q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.False(t, len(claimed) !=
		1 || claimed[0].ID !=
		run.
			ID)

	assertCurrentGenerationActiveClaim(t, ctx, run.ID)
}

func TestPgQue_CreatesRouteIdempotently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-route"))
	q := mustPgQueQueue(t)

	for range 2 {
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(ctx,
			run))
	}

	var routeRows, queueRows int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM strait_pgque_routes WHERE route_key = 'http'`,
	).Scan(&routeRows),
	)
	require.Equal(t, 1, routeRows)
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT COUNT(*)
		FROM pgque.queue q
		JOIN strait_pgque_routes r ON r.queue_name = q.queue_name
		WHERE r.route_key = 'http'`,
	).Scan(&queueRows))
	require.Equal(t, 1, queueRows)
}

func TestPgQue_MaintainRotatesEventTables(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-maintenance"))
	consumerName := "test-" + newID()
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:        10 * time.Millisecond,
		MaintenanceInterval: 10 * time.Millisecond,
		RotationPeriod:      time.Millisecond,
		ConsumerName:        consumerName,
		NackDelay:           10 * time.Millisecond,
		ReceiveWindow:       100,
	})

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx,
		run))
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed,

		1)

	var queueName string
	var beforeTable int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT r.queue_name, q.queue_cur_table
		FROM strait_pgque_routes r
		JOIN pgque.queue q ON q.queue_name = r.queue_name
		WHERE r.route_key = 'http'`,
	).Scan(&queueName,
		&beforeTable,
	))

	if _, err := testDB.Pool.Exec(ctx, `
		DELETE FROM pgque.subscription s
		USING pgque.consumer c, pgque.queue q
		WHERE s.sub_consumer = c.co_id
		  AND s.sub_queue = q.queue_id
		  AND q.queue_name = $1
		  AND c.co_name <> $2`, queueName, consumerName); err != nil {
		require.Failf(t, "test failure",

			"clean stale test subscriptions: %v", err)
	}
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	var latestTick int64
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT max(t.tick_id)
		FROM pgque.tick t
		JOIN pgque.queue q ON q.queue_id = t.tick_queue
		WHERE q.queue_name = $1`,

		queueName).Scan(&latestTick))

	if _, err := testDB.Pool.Exec(ctx, `SELECT pgque.register_consumer_at($1, $2, $3)`, queueName, consumerName, latestTick); err != nil {
		require.Failf(t, "test failure",

			"advance consumer tick: %v", err)
	}
	if _, err := testDB.Pool.Exec(ctx, `
		UPDATE pgque.queue
		SET queue_switch_time = NOW() - INTERVAL '1 hour',
		    queue_switch_step2 = (
		        SELECT pg_snapshot_xmin(t.tick_snapshot)::text::bigint - 1
		        FROM pgque.tick t
		        WHERE t.tick_queue = pgque.queue.queue_id
		          AND t.tick_id = $2
		    )
		WHERE queue_name = $1`, queueName, latestTick); err != nil {
		require.Failf(t, "test failure",

			"age pgque route queue: %v", err)
	}
	require.NoError(t, q.Maintain(ctx))

	var operations string
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT coalesce(string_agg(func_name || ':' || coalesce(func_arg, ''), ','), '')
		FROM pgque.maint_operations()`,
	).Scan(&operations))

	var rotationPeriod, switchAge string
	var switchStep2, tickXmin int64
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT q.queue_rotation_period::text,
		       age(now(), q.queue_switch_time)::text,
		       q.queue_switch_step2,
		       pg_snapshot_xmin(t.tick_snapshot)::text::bigint
		FROM pgque.queue q
		JOIN pgque.tick t ON t.tick_queue = q.queue_id
		WHERE q.queue_name = $1
		  AND t.tick_id = $2`,

		queueName, latestTick).Scan(&rotationPeriod, &switchAge, &switchStep2,
		&tickXmin))

	var afterTable int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT queue_cur_table
		FROM pgque.queue
		WHERE queue_name = $1`,

		queueName).Scan(&afterTable))
	require.NotEqual(t, beforeTable,

		afterTable)
}

func TestPgQue_ReplayedDeadLetterRunBecomesClaimable(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-dlq-replay"))
	q := mustPgQueQueue(t)

	run := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
	}
	require.NoError(t, q.Enqueue(ctx,
		run))
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.False(t, len(claimed) !=
		1 || claimed[0].ID !=
		run.
			ID)

	assertCurrentGenerationActiveClaim(t, ctx, run.ID)

	require.Equal(t, domain.RunStateRunning, claimed[0].Status)
	require.NoError(t, st.UpdateRunStatus(ctx, run.
		ID,
		domain.RunStateRunning,

		domain.
			RunStateDeadLetter, map[string]any{
			"error":          "manual replay regression",
			"failure_reason": domain.FailureReasonJobError,
		}))

	replayed := &domain.JobRun{
		ID: newID(), JobID: run.JobID, ProjectID: run.ProjectID,
		ReplayOfRunID: run.ID, TriggeredBy: domain.TriggerReplay,
	}
	scope, err := store.NewProjectScope(run.ProjectID)
	require.NoError(t, err)
	require.NoError(t, st.ReplayDeadLetter(ctx, scope, run.ID, nil, func(txCtx context.Context, tx store.DBTX) error {
		return q.EnqueueInTx(txCtx, tx, replayed)
	}))
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	var reclaimed []domain.JobRun
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		reclaimed, err = q.DequeueN(ctx, 1)
		require.NoError(t, err)

		if len(reclaimed) != 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.False(t, len(reclaimed) !=
		1 || reclaimed[0].ID !=
		replayed.ID)

	assertCurrentGenerationActiveClaim(t, ctx, replayed.ID)

	duplicate, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, duplicate)
}

func TestPgQue_ActivateDueRunsQueuesDelayedRunOnce(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	q := mustPgQueQueue(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-delayed-promotion"))
	run := &domain.JobRun{
		ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateScheduled,
		Attempt: 1, Priority: 7, TriggeredBy: domain.TriggerManual,
		ScheduledAt: new(time.Now().UTC().Add(-time.Minute)),
	}
	require.NoError(t, st.CreateRun(ctx, run))
	_, before := pgQueRunState(t, ctx, run.ID)

	promoted, err := q.ActivateDueRuns(ctx, 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, promoted)
	state, after := pgQueRunState(t, ctx, run.ID)
	require.Equal(t, domain.RunStateQueued, state)
	require.Equal(t, before+1, after)

	promotedAgain, err := q.ActivateDueRuns(ctx, 10)
	require.NoError(t, err)
	require.Zero(t, promotedAgain)
	require.Equal(t, 1, pgQueMoveEvents(t, ctx, []string{run.ID}, domain.RunStateScheduled, domain.RunStateQueued))

	require.NoError(t, q.ForceTick(ctx, "http"))
	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, run.ID, claimed[0].ID)
	require.Equal(t, domain.RunStateRunning, claimed[0].Status)
	assertCurrentGenerationActiveClaim(t, ctx, run.ID)
}

func TestPgQue_RequeuePausedJobRuns(t *testing.T) {
	t.Run("R1 a resumed run is stored queued, sent once and claimable", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		mustClean(t, ctx)
		st := mustStore(t)
		q := mustPgQueQueue(t)

		projectID := testutil.ID("project-pgque-paused-requeue")
		wf := testutil.MustCreatePipeline(t, ctx, st, &testutil.PipelineOpts{ProjectID: &projectID})
		stepJob := testutil.MustCreateJob(t, ctx, st, &testutil.JobOpts{ProjectID: &projectID})
		step := testutil.MustCreatePipelineStep(t, ctx, st, wf.ID, &testutil.PipelineStepOpts{JobID: &stepJob.ID})
		wfRun := testutil.MustCreatePipelineRun(t, ctx, st, wf.ID, &testutil.PipelineRunOpts{ProjectID: &projectID})

		run := &domain.JobRun{
			ID: newID(), JobID: stepJob.ID, ProjectID: projectID, Status: domain.RunStatePaused,
			Attempt: 1, Priority: 5, TriggeredBy: domain.TriggerPipeline,
		}
		require.NoError(t, st.CreateRun(ctx, run))
		testutil.MustCreatePipelineStepRun(t, ctx, st, wfRun.ID, step.ID, &testutil.PipelineStepRunOpts{JobRunID: &run.ID})
		_, before := pgQueRunState(t, ctx, run.ID)

		requeued, err := q.RequeuePausedJobRuns(ctx, wfRun.ID)
		require.NoError(t, err)
		require.EqualValues(t, 1, requeued)
		state, after := pgQueRunState(t, ctx, run.ID)
		require.Equal(t, domain.RunStateQueued, state)
		require.Equal(t, before+1, after)

		requeued, err = q.RequeuePausedJobRuns(ctx, wfRun.ID)
		require.NoError(t, err)
		require.Zero(t, requeued)
		require.Equal(t, 1, pgQueMoveEvents(t, ctx, []string{run.ID}, domain.RunStatePaused, domain.RunStateQueued))

		require.NoError(t, q.ForceTick(ctx, "http"))
		claimed, err := q.DequeueN(ctx, 1)
		require.NoError(t, err)
		require.Len(t, claimed, 1)
		require.Equal(t, run.ID, claimed[0].ID)
		assertCurrentGenerationActiveClaim(t, ctx, run.ID)
	})
}

func TestPgQue_ActivateDueRunsPromotesReadyRetries(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	q := queueOn(t, testutil.WakingPool(t, testDB.ConnStr))
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-ready-retry"))
	run := &domain.JobRun{
		ID: newID(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateQueued,
		Attempt: 2, Priority: 3, TriggeredBy: domain.TriggerManual,
	}
	require.NoError(t, st.CreateRun(ctx, run))
	require.NoError(t, st.ScheduleRetry(ctx, run.ID, time.Now().UTC().Add(time.Hour), 2))

	promoted, err := q.ActivateDueRuns(ctx, 10)
	require.NoError(t, err)
	require.Zero(t, promoted)
	_, before := pgQueRunState(t, ctx, run.ID)

	require.NoError(t, st.ScheduleRetry(ctx, run.ID, time.Now().UTC().Add(-time.Second), 2))
	listener := listenQueueWake(t, ctx)
	defer listener.Close(context.Background())

	promoted, err = q.ActivateDueRuns(ctx, 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, promoted)
	require.Equal(t, 1, countQueueWakeNotifications(t, ctx, listener))

	state, after := pgQueRunState(t, ctx, run.ID)
	require.Equal(t, domain.RunStateQueued, state)
	require.Equal(t, before, after, "releasing a retry is not a new claim generation")
	pending, err := st.CountPendingRetries(ctx)
	require.NoError(t, err)
	require.Zero(t, pending)

	require.NoError(t, q.ForceTick(ctx, "http"))
	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, run.ID, claimed[0].ID)
	require.Equal(t, 2, claimed[0].Attempt)
	assertCurrentGenerationActiveClaim(t, ctx, run.ID)
}

func TestPgQue_ActivateDueRunsPromotesRetriesWithDelayedBacklog(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	q := mustPgQueQueue(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-retry-fairness"))

	past := time.Now().UTC().Add(-time.Minute)
	delayedIDs := make([]string, 0, 2)
	for range 2 {
		run := &domain.JobRun{
			ID:          newID(),
			JobID:       job.ID,
			ProjectID:   job.ProjectID,
			Status:      domain.RunStateScheduled,
			Attempt:     1,
			Priority:    3,
			ScheduledAt: &past,
			TriggeredBy: domain.TriggerManual,
		}
		require.NoError(t, st.CreateRun(ctx,
			run))

		delayedIDs = append(delayedIDs, run.ID)
	}
	retryRun := &domain.JobRun{
		ID:          newID(),
		JobID:       job.ID,
		ProjectID:   job.ProjectID,
		Status:      domain.RunStateQueued,
		Attempt:     1,
		Priority:    3,
		TriggeredBy: domain.TriggerManual,
	}
	require.NoError(t, st.CreateRun(ctx,
		retryRun,
	))
	require.NoError(t, st.ScheduleRetry(ctx, retryRun.
		ID,
		past,
		2))

	promoted, err := q.ActivateDueRuns(ctx, 2)
	require.NoError(t, err)
	require.EqualValues(t, 2, promoted)

	require.Equal(t, 1, pgQueMoveEvents(t, ctx, delayedIDs, domain.RunStateScheduled, domain.RunStateQueued))
	pending, err := st.CountPendingRetries(ctx)
	require.NoError(t, err)
	require.Zero(t, pending, "the retry was released alongside the delayed run")

	promoted, err = q.ActivateDueRuns(ctx, 2)
	require.NoError(t, err)
	require.EqualValues(t, 1, promoted)
	require.Equal(t, 2, pgQueMoveEvents(t, ctx, delayedIDs, domain.RunStateScheduled, domain.RunStateQueued))
}

func TestPgQue_DequeueWindowDoesNotLoseUnseenBatchMessages(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-window"))
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "test-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 10,
	})

	want := 25
	for range want {
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(ctx,
			run))
	}
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	seen := make(map[string]struct{}, want)
	deadline := time.Now().Add(5 * time.Second)
	for len(seen) < want && time.Now().Before(deadline) {
		runs, err := q.DequeueN(ctx, 5)
		require.NoError(t, err)

		if len(runs) == 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		for _, run := range runs {
			if _, ok := seen[run.ID]; ok {
				require.Failf(t, "test failure",

					"duplicate claim for run %s", run.ID)
			}
			seen[run.ID] = struct{}{}
		}
	}
	require.Len(t, seen, want)
}

func TestPgQue_DequeueNFillsCapacityAcrossReceiveWindows(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-fill-window"))
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "test-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 5,
	})

	const want = 12
	runs := make([]*domain.JobRun, 0, want)
	for range want {
		runs = append(runs, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID})
	}
	inserted, err := q.EnqueueBatch(ctx, runs)
	require.NoError(t, err)
	require.EqualValues(t, want,
		inserted)
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	claimed, err := q.DequeueN(ctx, want)
	require.NoError(t, err)
	require.Len(t, claimed, want)

	seen := make(map[string]struct{}, want)
	for _, run := range claimed {
		seen[run.ID] = struct{}{}
	}
	require.Len(t, seen, want)
}

func TestPgQue_DequeueCatchesUpAcrossEmptyTickLag(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-empty-tick-lag"))
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "test-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 10,
	})

	primed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, primed)
	for i := range 12 {
		require.NoErrorf(t, q.ForceTick(ctx, "http"), "ForceTick empty %d", i)
	}

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx, run))
	require.NoError(t, q.ForceTick(ctx, "http"))

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, run.ID, claimed[0].ID)
}

// Two queues with one consumer name are two engine processes sharing the log.
func TestPgQue_TwoEnginesRaceForOneRun(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	t.Run("DUR-054 two engine processes racing for one run claim it once", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, mustStore(t), testutil.ID("project-pgque-claim-race"))
		consumer := "test-" + newID()
		engine := func() *queue.PgQueQueue {
			return queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
				TickInterval:  10 * time.Millisecond,
				ConsumerName:  consumer,
				NackDelay:     10 * time.Millisecond,
				ReceiveWindow: 100,
			})
		}
		first, second := engine(), engine()
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, first.Enqueue(ctx, run))
		require.NoError(t, first.ForceTick(ctx, "http"))

		var claims [2][]domain.JobRun
		var errs [2]error
		start := make(chan struct{})
		wg := tasks.New(t)
		for i, q := range []*queue.PgQueQueue{first, second} {
			wg.Go(func() {
				<-start
				claims[i], errs[i] = q.DequeueN(ctx, 1)
			})
		}
		close(start)
		wg.Wait()

		require.NoError(t, errs[0])
		require.NoError(t, errs[1])
		claimed := append(claims[0], claims[1]...)
		require.Len(t, claimed, 1)
		require.Equal(t, run.ID, claimed[0].ID)
		again, err := second.DequeueN(ctx, 1)
		require.NoError(t, err)
		require.Empty(t, again, "a claimed run is refused to the other engine")
	})
}

func TestPgQue_ConcurrentDequeueDrainsSingleBatchWithoutDuplicates_RUNS192(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-concurrent-batch"))
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "test-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 100,
	})

	const want = 120
	runs := make([]*domain.JobRun, 0, want)
	for range want {
		runs = append(runs, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID})
	}
	inserted, err := q.EnqueueBatch(ctx, runs)
	require.NoError(t, err)
	require.EqualValues(t, want,
		inserted,
	)
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	var mu sync.Mutex
	seen := make(map[string]struct{}, want)
	errCh := make(chan error, 1)
	start := make(chan struct{})
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			<-start
			for {
				mu.Lock()
				done := len(seen) >= want
				mu.Unlock()
				if done {
					return
				}
				claimed, err := q.DequeueN(ctx, 4)
				if err != nil {
					select {
					case errCh <- err:
					default:
					}
					return
				}
				if len(claimed) == 0 {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				mu.Lock()
				for _, run := range claimed {
					if _, ok := seen[run.ID]; ok {
						mu.Unlock()
						select {
						case errCh <- fmt.Errorf("duplicate claim for run %s", run.ID):
						default:
						}
						return
					}
					seen[run.ID] = struct{}{}
				}
				mu.Unlock()
			}
		})
	}
	close(start)

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case err := <-errCh:
		require.Failf(t, "test failure", "concurrent dequeue: %v", err)
	case <-done:
	case <-ctx.Done():
		require.Failf(t, "test failure", "timed out waiting for concurrent dequeue: claimed %d of %d", len(seen), want)
	}
	require.Len(t, seen, want)
}

func TestPgQue_DequeueUsesTheCurrentPriority(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-priority-events"))
	q := mustPgQueQueue(t)

	low := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Priority:  1,
	}
	high := &domain.JobRun{
		ID:        newID(),
		JobID:     job.ID,
		ProjectID: job.ProjectID,
		Priority:  50,
	}
	require.NoError(t, q.Enqueue(ctx,
		low))
	require.NoError(t, q.Enqueue(ctx,
		high))

	_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET priority = 100 WHERE id = $1`, low.ID)
	require.NoError(t, err)
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed,

		1)
	require.Equal(t, low.ID,

		claimed[0].ID)
	require.Equal(t, 100, claimed[0].
		Priority)
}

func TestPgQue_ClaimMovesTheRunToRunning(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-state-claim"))
	q := mustPgQueQueue(t)

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx,
		run))
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.False(t, len(claimed) !=
		1 || claimed[0].Status !=
		domain.RunStateRunning,
	)

	assertCurrentGenerationActiveClaim(t, ctx, run.ID)
	var leased bool
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT heartbeat_at + lease_duration > now() FROM run_attempts WHERE run_id = $1`, run.ID).Scan(&leased))
	require.True(t, leased)

	got, err := st.GetRun(ctx, run.ID)
	require.NoError(t, err)
	require.Equal(t, domain.RunStateRunning, got.Status)
	require.NotNil(t, got.StartedAt)
}

func TestPgQue_TerminalTransitionReleasesTheClaim(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-active-claim-terminal"))
	q := mustPgQueQueue(t)

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx,
		run))
	require.NoError(t, q.ForceTick(ctx,
		"http"))

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.False(t, len(claimed) !=
		1 || claimed[0].Status !=
		domain.RunStateRunning,
	)

	finishedAt := time.Now().UTC()
	require.NoError(t, st.UpdateRunStatus(ctx, run.
		ID,
		domain.RunStateRunning,

		domain.
			RunStateCompleted, map[string]any{"finished_at": finishedAt}))

	var slots int
	var outcome string
	require.NoError(t, testDB.Pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM run_slots WHERE run_id = $1),
		       (SELECT outcome FROM run_attempts WHERE run_id = $1)`, run.ID).Scan(&slots, &outcome))
	require.Zero(t, slots)
	require.Equal(t, "succeeded", outcome)
	state, _ := pgQueRunState(t, ctx, run.ID)
	require.Equal(t, domain.RunStateCompleted, state)
}

func TestPgQue_SlotsEnforceLimitedConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-active-claim-counts"))
	q := mustPgQueQueue(t)

	runs := []*domain.JobRun{
		{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID},
		{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID},
	}
	for _, run := range runs {
		require.NoError(t, q.Enqueue(ctx,
			run))
	}
	pgQueLimitJob(t, ctx, job.ID, 1)

	claimed, err := q.DequeueN(ctx, 2)
	require.NoError(t, err)
	require.Len(t, claimed,

		1)

	require.Equal(t, 1, pgQueSlots(t, ctx, job.ID))
	require.NoError(t, st.UpdateRunStatus(ctx, claimed[0].ID, domain.
		RunStateRunning,

		domain.RunStateCompleted,
		map[string]any{"finished_at": time.Now()}))

	require.Zero(t, pgQueSlots(t, ctx, job.ID))

	// The finish releases the parked run, which the next tick makes readable.
	var next []domain.JobRun
	require.Eventually(t, func() bool {
		next, err = q.DequeueN(ctx, 2)
		return err != nil || len(next) > 0
	}, 5*time.Second, 5*time.Millisecond)
	require.NoError(t, err)
	require.Len(t, next, 1)
	require.NotEqual(t, claimed[0].ID,
		next[0].ID,
	)
}

func TestPgQue_ConcurrentLimitedClaimsAdmitTheLimit(t *testing.T) {
	t.Run("RUNS-187 concurrent claims at the limit admit exactly the limit (strait-v2-plan#9)", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		mustClean(t, ctx)
		st := mustStore(t)
		job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-active-claim-serialized"))
		q := mustPgQueQueue(t)

		for range 2 {
			run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
			require.NoError(t, q.Enqueue(ctx,
				run))
		}
		pgQueLimitJob(t, ctx, job.ID, 1)
		require.NoError(t, q.ForceTick(ctx,
			"http"))

		start := make(chan struct{})
		errCh := make(chan error, 8)
		claimedCh := make(chan []domain.JobRun, 8)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() {
				<-start
				claimed, err := q.DequeueN(ctx, 1)
				if err != nil {
					errCh <- err
					return
				}
				claimedCh <- claimed
			})
		}
		close(start)
		wg.Wait()
		close(errCh)
		close(claimedCh)

		for err := range errCh {
			require.Failf(t, "test failure",

				"DequeueN: %v", err)
		}
		claimedIDs := make(map[string]struct{})
		for claimed := range claimedCh {
			for _, run := range claimed {
				if _, ok := claimedIDs[run.ID]; ok {
					require.Failf(t, "test failure",

						"duplicate claim for run %s", run.ID)
				}
				claimedIDs[run.ID] = struct{}{}
			}
		}
		require.Len(t, claimedIDs,

			1)

		require.Equal(t, 1, pgQueSlots(t, ctx, job.ID))
	})
}

func TestPgQue_StaleGenerationEventIsIgnored(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-stale-generation"))
	q := mustPgQueQueue(t)

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx,
		run))

	if _, err := testDB.Pool.Exec(ctx, `UPDATE runs SET ready_generation = ready_generation + 1 WHERE id = $1`, run.ID); err != nil {
		require.Failf(t, "test failure",

			"bump ready generation: %v", err)
	}

	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Empty(t, claimed)
}

func TestPgQue_DequeueNForWorkerQueuesFiltersByEnvironment(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	projectID := testutil.ID("project-pgque-worker-env")
	prodEnvID := mustCreateEnvironment(t, ctx, st, projectID, "production")
	stagingEnvID := mustCreateEnvironment(t, ctx, st, projectID, "staging")
	prodJob := mustCreateJob(t, ctx, st, projectID)
	markWorkerJobQueueEnvironment(t, ctx, prodJob, "priority", prodEnvID)
	stagingJob := mustCreateJob(t, ctx, st, projectID)
	markWorkerJobQueueEnvironment(t, ctx, stagingJob, "priority", stagingEnvID)
	q := mustPgQueQueue(t)

	prodRun := &domain.JobRun{ID: newID(), JobID: prodJob.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeWorker, QueueName: "priority"}
	require.NoError(t, q.Enqueue(ctx,
		prodRun))

	stagingRun := &domain.JobRun{ID: newID(), JobID: stagingJob.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeWorker, QueueName: "priority"}
	require.NoError(t, q.Enqueue(ctx,
		stagingRun,
	))

	stagingBatch, err := q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{{ProjectID: projectID, QueueName: "priority", EnvironmentID: stagingEnvID}})
	require.NoError(t, err)
	require.False(t, len(stagingBatch) != 1 || stagingBatch[0].
		ID != stagingRun.
		ID,
	)

	prodBatch, err := q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{{ProjectID: projectID, QueueName: "priority", EnvironmentID: prodEnvID}})
	require.NoError(t, err)
	require.False(t, len(prodBatch) !=
		1 || prodBatch[0].ID !=
		prodRun.ID)
}

// Two workers with room for one and for three runs serve a queue each. The room is not shared: four runs of the
// first queue would leave three with no worker to go to.
func TestPgQue_DequeueForWorkerSlots(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	projectID := testutil.ID("project-pgque-worker-slots")
	environmentID := mustCreateEnvironment(t, ctx, st, projectID, "production")
	q := mustPgQueQueue(t)
	slots := domain.WorkerQueueAvailability{SlotsAvailable: 4, Free: map[domain.WorkerQueueRef]int{}}
	free := map[string]int{"small": 1, "large": 3}
	for name, n := range free {
		job := mustCreateJob(t, ctx, st, projectID)
		markWorkerJobQueueEnvironment(t, ctx, job, name, environmentID)
		for range 5 {
			require.NoError(t, q.Enqueue(ctx, &domain.JobRun{
				ID: newID(), JobID: job.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeWorker, QueueName: name,
			}))
		}
		ref := domain.WorkerQueueRef{ProjectID: projectID, QueueName: name, EnvironmentID: environmentID}
		slots.Queues, slots.Free[ref] = append(slots.Queues, ref), n
	}

	claimed, err := q.DequeueForWorkerSlots(ctx, 10, slots)
	require.NoError(t, err)
	got := lo.CountValuesBy(claimed, func(run domain.JobRun) string { return run.WorkerRoute.QueueName })
	require.Equal(t, free, got, "each queue gets what its own workers have room for")
}

func TestPgQue_ReconcileReadyRunsPreservesWorkerEnvironmentRoutes(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	projectID := testutil.ID("project-pgque-worker-repair-env")
	prodEnvID := mustCreateEnvironment(t, ctx, st, projectID, "production")
	stagingEnvID := mustCreateEnvironment(t, ctx, st, projectID, "staging")
	prodJob := mustCreateJob(t, ctx, st, projectID)
	markWorkerJobQueueEnvironment(t, ctx, prodJob, "priority", prodEnvID)
	stagingJob := mustCreateJob(t, ctx, st, projectID)
	markWorkerJobQueueEnvironment(t, ctx, stagingJob, "priority", stagingEnvID)
	q := mustPgQueQueue(t)

	prodRun := &domain.JobRun{
		ID:            newID(),
		JobID:         prodJob.ID,
		ProjectID:     projectID,
		Status:        domain.RunStateQueued,
		ExecutionMode: domain.ExecutionModeWorker,
		QueueName:     "priority",
		Priority:      8,
	}
	require.NoError(t, st.CreateRun(ctx,
		prodRun,
	))

	stagingRun := &domain.JobRun{
		ID:            newID(),
		JobID:         stagingJob.ID,
		ProjectID:     projectID,
		Status:        domain.RunStateQueued,
		ExecutionMode: domain.ExecutionModeWorker,
		QueueName:     "priority",
		Priority:      9,
	}
	require.NoError(t, st.CreateRun(ctx,
		stagingRun,
	))

	beforeRepair, err := q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{{
		ProjectID:     projectID,
		QueueName:     "priority",
		EnvironmentID: stagingEnvID,
	}})
	require.NoError(t, err)
	require.Empty(t, beforeRepair)

	repaired, err := q.ReconcileReadyRuns(ctx, 10)
	require.NoError(t, err)
	require.EqualValues(t, 2, repaired)

	repairedAgain, err := q.ReconcileReadyRuns(ctx, 10)
	require.NoError(t, err)
	require.EqualValues(t, 0, repairedAgain)

	stagingBatch, err := q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{{
		ProjectID:     projectID,
		QueueName:     "priority",
		EnvironmentID: stagingEnvID,
	}})
	require.NoError(t, err)
	require.False(t, len(stagingBatch) != 1 || stagingBatch[0].
		ID != stagingRun.
		ID,
	)

	prodBatch, err := q.DequeueNForWorkerQueues(ctx, 1, []domain.WorkerQueueRef{{
		ProjectID:     projectID,
		QueueName:     "priority",
		EnvironmentID: prodEnvID,
	}})
	require.NoError(t, err)
	require.False(t, len(prodBatch) !=
		1 || prodBatch[0].ID !=
		prodRun.ID)

	assertCurrentGenerationActiveClaim(t, ctx, stagingRun.ID)
	assertCurrentGenerationActiveClaim(t, ctx, prodRun.ID)
}

func TestPgQue_WorkerEnvironmentClaimsAreUniqueAndComplete(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	projectID := testutil.ID("project-pgque-worker-env-invariants")
	prodEnvID := mustCreateEnvironment(t, ctx, st, projectID, "production")
	stagingEnvID := mustCreateEnvironment(t, ctx, st, projectID, "staging")
	prodJob := mustCreateJob(t, ctx, st, projectID)
	markWorkerJobQueueEnvironment(t, ctx, prodJob, "priority", prodEnvID)
	stagingJob := mustCreateJob(t, ctx, st, projectID)
	markWorkerJobQueueEnvironment(t, ctx, stagingJob, "priority", stagingEnvID)
	q := mustPgQueQueue(t)

	const runsPerEnvironment = 12
	prodWant := make(map[string]struct{}, runsPerEnvironment)
	stagingWant := make(map[string]struct{}, runsPerEnvironment)
	for range runsPerEnvironment {
		prodRun := &domain.JobRun{ID: newID(), JobID: prodJob.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeWorker, QueueName: "priority"}
		require.NoError(t, q.Enqueue(ctx,
			prodRun))

		prodWant[prodRun.ID] = struct{}{}

		stagingRun := &domain.JobRun{ID: newID(), JobID: stagingJob.ID, ProjectID: projectID, ExecutionMode: domain.ExecutionModeWorker, QueueName: "priority"}
		require.NoError(t, q.Enqueue(ctx,
			stagingRun,
		))

		stagingWant[stagingRun.ID] = struct{}{}
	}

	type claimResult struct {
		name string
		runs []domain.JobRun
		err  error
	}
	results := make(chan claimResult, 2)
	var wg sync.WaitGroup
	claimWorkerRuns := func(name, envID string) {
		defer wg.Done()
		claimed := make([]domain.JobRun, 0, runsPerEnvironment)
		for len(claimed) < runsPerEnvironment {
			if err := ctx.Err(); err != nil {
				results <- claimResult{name: name, runs: claimed, err: err}
				return
			}
			batch, err := q.DequeueNForWorkerQueues(ctx, 3, []domain.WorkerQueueRef{{
				ProjectID:     projectID,
				QueueName:     "priority",
				EnvironmentID: envID,
			}})
			if err != nil {
				results <- claimResult{name: name, runs: claimed, err: err}
				return
			}
			if len(batch) == 0 {
				time.Sleep(5 * time.Millisecond)
				continue
			}
			claimed = append(claimed, batch...)
		}
		results <- claimResult{name: name, runs: claimed}
	}

	wg.Add(2)
	go claimWorkerRuns("production", prodEnvID)
	go claimWorkerRuns("staging", stagingEnvID)
	wg.Wait()
	close(results)

	claimedByRun := make(map[string]string, runsPerEnvironment*2)
	for result := range results {
		require.NoError(t, result.
			err)
		require.Len(t, result.runs,

			runsPerEnvironment,
		)

		for _, run := range result.runs {
			if previous, ok := claimedByRun[run.ID]; ok {
				require.Failf(t, "test failure",

					"run %s claimed by both %s and %s", run.ID, previous, result.name)
			}
			claimedByRun[run.ID] = result.name
			switch result.name {
			case "production":
				if _, ok := prodWant[run.ID]; !ok {
					require.Failf(t, "test failure",

						"production worker claimed run %s outside production environment", run.ID)
				}
			case "staging":
				if _, ok := stagingWant[run.ID]; !ok {
					require.Failf(t, "test failure",

						"staging worker claimed run %s outside staging environment", run.ID)
				}
			default:
				require.Failf(t, "test failure", "unexpected worker result %q", result.name)
			}
		}
	}
	require.Len(t, claimedByRun,

		runsPerEnvironment*
			2,
	)

	allRunIDs := make([]string, 0, runsPerEnvironment*2)
	for runID := range prodWant {
		if _, ok := claimedByRun[runID]; !ok {
			require.Failf(t, "test failure",

				"production run %s was never claimed", runID)
		}
		allRunIDs = append(allRunIDs, runID)
	}
	for runID := range stagingWant {
		if _, ok := claimedByRun[runID]; !ok {
			require.Failf(t, "test failure",

				"staging run %s was never claimed", runID)
		}
		allRunIDs = append(allRunIDs, runID)
	}

	var claimRows, distinctClaimedRuns int
	require.NoError(t, testDB.
		Pool.QueryRow(ctx,
		`
		SELECT COUNT(*), COUNT(DISTINCT run_id)
		FROM run_slots
		WHERE run_id = ANY($1::uuid[])`,

		allRunIDs,
	).Scan(&claimRows, &distinctClaimedRuns))
	require.False(t, claimRows !=
		runsPerEnvironment*
			2 ||
		distinctClaimedRuns !=
			runsPerEnvironment*
				2)
}

func TestPgQue_MaxConcurrencyEnforced(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-concurrency"))
	q := mustPgQueQueue(t)

	runs := []*domain.JobRun{
		{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID},
		{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID},
	}
	for _, run := range runs {
		require.NoError(t, q.Enqueue(ctx,
			run))
	}
	pgQueLimitJob(t, ctx, job.ID, 1)

	claimed, err := q.DequeueN(ctx, 2)
	require.NoError(t, err)
	require.Len(t, claimed,

		1)
}

// TestPgQue_EnqueueUsesTheTransactionOnItsContext covers a caller that holds a transaction, as an API
// request does: the run is stored in that transaction, not in one of its own that would hold a second
// connection, so it commits and rolls back with the caller's.
func TestPgQue_EnqueueUsesTheTransactionOnItsContext(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-held-tx"))
	q := mustPgQueQueue(t)
	// The first enqueue sets the route up, which no transaction waits for.
	require.NoError(t, q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}))

	runCount := func(id string) int {
		var count int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE id = $1`, id).Scan(&count))
		return count
	}

	t.Run("RUNS-296 the run is not visible before the caller commits", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(store.ContextWithTx(ctx, tx), run))
		assert.Zero(t, runCount(run.ID), "the run committed on a connection of its own")
		require.NoError(t, tx.Commit(ctx))
		assert.Equal(t, 1, runCount(run.ID))
	})

	t.Run("RUNS-296 the run goes with a caller that rolls back", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(store.ContextWithTx(ctx, tx), run))
		require.NoError(t, tx.Rollback(ctx))
		assert.Zero(t, runCount(run.ID))
	})

	t.Run("RUNS-296 a refused enqueue leaves the caller's transaction usable and writes nothing", func(t *testing.T) {
		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		refused := &domain.JobRun{ID: newID(), JobID: newID(), ProjectID: job.ProjectID, IdempotencyKey: "held-tx-refused"}
		require.Error(t, q.Enqueue(store.ContextWithTx(ctx, tx), refused))

		var one int
		require.NoError(t, tx.QueryRow(ctx, `SELECT 1`).Scan(&one), "the transaction is still usable")
		var claimed int
		require.NoError(t, tx.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE project_id = $1 AND idempotency_key = 'held-tx-refused'`, job.ProjectID).Scan(&claimed))
		assert.Zero(t, claimed)

		accepted := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
		require.NoError(t, q.Enqueue(store.ContextWithTx(ctx, tx), accepted), "the next enqueue of the transaction works")
	})
}

// A claim that comes right after another one on the same route still sees the event it was woken
// for: it waits out the rest of the forced-tick gap instead of finding the queue empty, which
// would leave the event to the next poll.
func TestPgQue_ClaimWaitsOutTheForcedTickGap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-tick-gap"))
	const gap = 300 * time.Millisecond
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ForcedTickGap: gap,
		ConsumerName:  "test-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 100,
	})

	first := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx, first))
	claimed, err := q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	require.Equal(t, first.ID, claimed[0].ID)

	second := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx, second))
	started := time.Now()
	claimed, err = q.DequeueN(ctx, 1)
	require.NoError(t, err)
	require.Len(t, claimed, 1, "the claim found the queue empty inside the gap")
	assert.Equal(t, second.ID, claimed[0].ID)
	assert.Less(t, time.Since(started), 3*gap)
}

// A claim that took every event of a batch smaller than the receive window returns at once. The
// next batch can only hold events that arrived later, and each of those woke the executor itself,
// so waiting for it would hold back the runs already claimed.
func TestPgQue_ClaimOfASmallBatchDoesNotLookForAnotherBatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	mustClean(t, ctx)
	st := mustStore(t)
	job := mustCreateJob(t, ctx, st, testutil.ID("project-pgque-small-batch"))
	const gap = 2 * time.Second
	q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ForcedTickGap: gap,
		ConsumerName:  "test-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 100,
	})

	run := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: job.ProjectID}
	require.NoError(t, q.Enqueue(ctx, run))
	started := time.Now()
	claimed, err := q.DequeueN(ctx, 8)
	require.NoError(t, err)
	require.Len(t, claimed, 1)
	assert.Less(t, time.Since(started), gap/2, "the claim looked for a second batch, which waits out the tick gap")
}
