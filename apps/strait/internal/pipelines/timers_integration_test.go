//go:build integration

package pipelines_test

import (
	"context"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// timerStack is a real engine, callback and timer driver over one project.
type timerStack struct {
	db      *testutil.TestDB
	queries *store.Queries
	engine  *pipelines.PipelineEngine
	driver  *pipelines.TimerDriver
	project string
	jobID   string

	queue       *queue.PgQueQueue
	callback    *pipelines.StepCallback
	maxParallel int
	// undoOnFailure makes the pipelines of run undo a failed run by themselves.
	undoOnFailure bool
}

func newTimerStack(t *testing.T) *timerStack {
	t.Helper()
	ctx := context.Background()
	db := pipelineTestDB(t)
	require.NoError(t, db.CleanTables(ctx))

	s := &timerStack{db: db, queries: store.New(db.Pool), project: testutil.ID("timers")}
	require.NoError(t, s.queries.CreateProject(ctx, &domain.Project{ID: s.project, OrgID: testutil.ID("timers-org"), Name: "timers"}))
	s.jobID = testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID

	logger := slog.New(slog.DiscardHandler)
	q := queue.NewPgQueQueue(db.Pool, queue.NewPostgresRunWriter(db.Pool), queue.PgQueConfig{ConsumerName: "timers"})
	s.queue = q
	engine, callback := newPipelineStack(s.queries, q, logger)
	s.engine, s.callback = engine, callback
	s.driver = pipelines.NewTimerDriver(s.queries, callback, db.Pool.Config().ConnString(), logger)
	return s
}

// run defines a pipeline of steps and triggers it.
func (s *timerStack) run(t *testing.T, steps ...domain.PipelineStep) *domain.PipelineRun {
	t.Helper()
	ctx := context.Background()
	wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
	if s.maxParallel > 0 {
		_, err := s.db.Pool.Exec(ctx, `UPDATE pipelines SET max_parallel_steps = $2 WHERE id = $1`, wf.ID, s.maxParallel)
		require.NoError(t, err)
	}
	if s.undoOnFailure {
		_, err := s.db.Pool.Exec(ctx, `UPDATE pipelines SET undo_on_failure = true WHERE id = $1`, wf.ID)
		require.NoError(t, err)
	}
	for i := range steps {
		step := steps[i]
		step.PipelineID = wf.ID
		if step.StepType == domain.PipelineStepTypeJob && step.JobID == "" {
			step.JobID = s.jobID
		}
		require.NoError(t, s.queries.CreatePipelineStep(ctx, &step))
	}
	require.NoError(t, s.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
	run, err := s.engine.TriggerPipeline(ctx, wf.ID, s.project, nil, domain.TriggerManual, nil, nil)
	require.NoError(t, err)
	return run
}

func (s *timerStack) step(t *testing.T, pipelineRunID, ref string) *domain.PipelineStepRun {
	t.Helper()
	step, err := s.queries.GetStepRunByPipelineRunAndRef(context.Background(), pipelineRunID, ref)
	require.NoError(t, err)
	require.NotNil(t, step)
	return step
}

func (s *timerStack) status(t *testing.T, pipelineRunID string) domain.PipelineRunStatus {
	t.Helper()
	run, err := s.queries.GetPipelineRun(context.Background(), pipelineRunID)
	require.NoError(t, err)
	return run.Status
}

// timers returns how many seconds from now each timer of the project is due.
func (s *timerStack) timers(t *testing.T) map[store.TimerKind][]float64 {
	t.Helper()
	rows, err := s.db.Pool.Query(context.Background(),
		`SELECT kind, extract(epoch FROM fire_at - now())::float8 FROM timers WHERE project_id = $1`, s.project)
	require.NoError(t, err)
	defer rows.Close()
	due := map[store.TimerKind][]float64{}
	for rows.Next() {
		var kind store.TimerKind
		var seconds float64
		require.NoError(t, rows.Scan(&kind, &seconds))
		due[kind] = append(due[kind], seconds)
	}
	require.NoError(t, rows.Err())
	return due
}

type approvalRow struct {
	status, approvedBy, errorText string
	approvedAt                    *time.Time
}

func (s *timerStack) approvalRow(t *testing.T, pipelineRunID string) approvalRow {
	t.Helper()
	var row approvalRow
	require.NoError(t, s.db.Pool.QueryRow(context.Background(), `
		SELECT status, COALESCE(approved_by, ''), COALESCE(error, ''), approved_at
		FROM pipeline_step_approvals WHERE pipeline_run_id = $1`, pipelineRunID).
		Scan(&row.status, &row.approvedBy, &row.errorText, &row.approvedAt))
	return row
}

// fire makes the timers of the given kinds due and fires one batch.
func (s *timerStack) fire(t *testing.T, kinds ...store.TimerKind) int {
	t.Helper()
	ctx := context.Background()
	_, err := s.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() - interval '1 millisecond' WHERE kind = ANY($1)`, kinds)
	require.NoError(t, err)
	taken, err := s.driver.FireDue(ctx)
	require.NoError(t, err)
	return taken
}

func TestTimerDriver(t *testing.T) {
	ctx := context.Background()

	t.Run("PIPE-109 a sleep step is completed by its timer and the pipeline goes on", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t,
			domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600},
			domain.PipelineStep{StepRef: "next", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"nap"}},
		)
		due := s.timers(t)
		require.Len(t, due[store.TimerSleep], 1)
		assert.InDelta(t, 3600, due[store.TimerSleep][0], 30)

		taken, err := s.driver.FireDue(ctx)
		require.NoError(t, err)
		assert.Zero(t, taken, "a timer that is not due does not fire")

		require.Equal(t, 1, s.fire(t, store.TimerSleep))

		nap := s.step(t, run.ID, "nap")
		assert.Equal(t, domain.StepCompleted, nap.Status)
		assert.Contains(t, string(nap.Output), "slept_for_secs")
		next := s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepRunning, next.Status)
		assert.NotEmpty(t, next.JobRunID)
		assert.Empty(t, s.timers(t)[store.TimerSleep])
		assert.Zero(t, s.fire(t, store.TimerSleep), "a fired timer is gone")
	})

	t.Run("PIPE-107 an event wait that times out fails its step and the run", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{StepRef: "wait", StepType: domain.PipelineStepTypeWaitForEvent, EventKey: "go", EventTimeoutSecs: 600})
		due := s.timers(t)
		require.Len(t, due[store.TimerEventTimeout], 1)
		assert.InDelta(t, 600, due[store.TimerEventTimeout][0], 30)

		require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))
		// The relay exports the timed out wait from the event this change commits
		// with, so the timer records nothing of its own.
		var timedOut int
		require.NoError(t, s.db.Pool.QueryRow(ctx, `
			SELECT count(*) FROM event_outbox
			WHERE topic = 'event_trigger.state_changed' AND payload->>'state' = 'timed_out'
			  AND payload->>'pipeline_run_id' = $1`, run.ID).Scan(&timedOut))
		assert.Equal(t, 1, timedOut)

		step := s.step(t, run.ID, "wait")
		assert.Equal(t, domain.StepFailed, step.Status)
		assert.Equal(t, "event trigger timed out", step.Error)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
	})

	t.Run("PIPE-119 APPR-084 an approval that times out fails its step as an approval timeout", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{
			StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
			ApprovalTimeoutSecs: 600, ApprovalApprovers: []string{"user:reviewer"},
		})
		require.Len(t, s.timers(t)[store.TimerApprovalTimeout], 1)

		// The shadow event trigger comes due at the same instant. Alone it must
		// leave the decision to the approval.
		require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))
		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "ok").Status)

		require.Equal(t, 1, s.fire(t, store.TimerApprovalTimeout))

		step := s.step(t, run.ID, "ok")
		assert.Equal(t, domain.StepFailed, step.Status)
		assert.Equal(t, "approval timed out", step.Error)
		assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
		var waiting int
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM event_triggers WHERE pipeline_run_id = $1 AND status = 'waiting'`, run.ID).Scan(&waiting))
		assert.Zero(t, waiting)
	})

	t.Run("APPR-009 an approval with no timeout keeps waiting when its shadow event trigger comes due", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{
			StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
			ApprovalApprovers: []string{"user:reviewer"},
		})
		assert.Empty(t, s.timers(t)[store.TimerApprovalTimeout], "the approval row has no expiry, so no timer ends it")

		// The shadow event trigger carries the default event timeout. The approval row says it
		// waits without end, so the trigger coming due must not fail the step.
		s.fire(t, store.TimerEventTimeout)

		step := s.step(t, run.ID, "ok")
		assert.Equal(t, domain.StepWaiting, step.Status)
		assert.Empty(t, step.Error)
		assert.Equal(t, domain.WfStatusRunning, s.status(t, run.ID))
		var pending int
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM pipeline_step_approvals WHERE pipeline_run_id = $1 AND status = 'pending'`, run.ID).Scan(&pending))
		assert.Equal(t, 1, pending)
	})

	t.Run("PIPE-141 a pipeline run past its timeout ends timed_out with its open steps canceled", func(t *testing.T) {
		s := newTimerStack(t)
		wf := testutil.MustCreatePipeline(t, ctx, s.queries, &testutil.PipelineOpts{ProjectID: &s.project})
		testutil.MustCreatePipelineStep(t, ctx, s.queries, wf.ID, &testutil.PipelineStepOpts{JobID: &s.jobID})
		_, err := s.db.Pool.Exec(ctx, `UPDATE pipelines SET timeout_secs = 900 WHERE id = $1`, wf.ID)
		require.NoError(t, err)
		require.NoError(t, s.queries.CreatePipelineVersionSnapshot(ctx, wf.ID, wf.Version))
		run, err := s.engine.TriggerPipeline(ctx, wf.ID, s.project, nil, domain.TriggerManual, nil, nil)
		require.NoError(t, err)
		due := s.timers(t)
		require.Len(t, due[store.TimerPipelineTimeout], 1)
		assert.InDelta(t, 900, due[store.TimerPipelineTimeout][0], 30)

		require.Equal(t, 1, s.fire(t, store.TimerPipelineTimeout))

		assert.Equal(t, domain.WfStatusTimedOut, s.status(t, run.ID))
		var canceledSteps, canceledRuns int
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT count(*) FILTER (WHERE s.status = 'canceled'), count(*) FILTER (WHERE r.state = 'canceled')
			 FROM pipeline_step_runs s JOIN runs r ON r.id = s.job_run_id WHERE s.pipeline_run_id = $1`,
			run.ID).Scan(&canceledSteps, &canceledRuns))
		assert.Equal(t, 1, canceledSteps)
		assert.Equal(t, 1, canceledRuns)
	})

	for _, action := range []string{"approve", "reject"} {
		t.Run("PIPE-121 a cost gate that times out with default action "+action, func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, domain.PipelineStep{
				StepRef: "spend", StepType: domain.PipelineStepTypeJob,
				CostGateThresholdMicrousd: 1, CostGateTimeoutSecs: 600, CostGateDefaultAction: action,
			})
			require.Equal(t, domain.StepWaiting, s.step(t, run.ID, "spend").Status)

			require.Equal(t, 1, s.fire(t, store.TimerApprovalTimeout))

			approval, err := s.queries.GetPipelineStepApprovalByStepRunID(ctx, s.step(t, run.ID, "spend").ID)
			require.NoError(t, err)
			require.NotNil(t, approval)
			step := s.step(t, run.ID, "spend")
			if action == "approve" {
				assert.Equal(t, domain.ApprovalStatusApproved, approval.Status)
				assert.Equal(t, "system:cost-gate-timeout", approval.ApprovedBy)
				assert.NotEqual(t, domain.StepFailed, step.Status)
			} else {
				assert.Equal(t, "timed_out", approval.Status)
				assert.Equal(t, domain.StepFailed, step.Status)
			}
			assert.Empty(t, s.timers(t)[store.TimerApprovalTimeout])
		})
	}

	t.Run("APPR-039 an expired approval sends one expired notice", func(t *testing.T) {
		s := newTimerStack(t)
		require.NoError(t, s.queries.CreateNotificationChannel(ctx, &domain.NotificationChannel{
			ProjectID: s.project, ChannelType: "webhook", Name: "ops",
			Config: []byte(`{"url":"https://example.com/hook"}`), Enabled: true,
		}))
		s.run(t, domain.PipelineStep{
			StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
			ApprovalTimeoutSecs: 600, ApprovalApprovers: []string{"user:reviewer"},
		})

		require.Equal(t, 1, s.fire(t, store.TimerApprovalTimeout))

		var expired int
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM notification_deliveries WHERE project_id = $1 AND event_type = $2`,
			s.project, domain.NotificationEventApprovalExpired).Scan(&expired))
		assert.Equal(t, 1, expired)
	})

	for _, finished := range []bool{false, true} {
		name := "PIPE-107 a job run whose event wait times out ends timed_out"
		if finished {
			name = "PIPE-107 a job run that already ended is left alone by its wait timeout"
		}
		t.Run(name, func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, domain.PipelineStep{StepRef: "work", StepType: domain.PipelineStepTypeJob})
			runID := s.step(t, run.ID, "work").JobRunID
			require.NoError(t, s.queries.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
			to := domain.RunStateWaiting
			if finished {
				to = domain.RunStateCompleted
			}
			require.NoError(t, s.queries.UpdateRunStatus(ctx, runID, domain.RunStateRunning, to, nil))
			require.NoError(t, s.queries.CreateEventTrigger(ctx, &domain.EventTrigger{
				ID: testutil.ID("job-wait"), EventKey: testutil.ID("job-wait-key"), ProjectID: s.project,
				SourceType: domain.EventSourceJobRun, JobRunID: runID, Status: domain.EventTriggerStatusWaiting,
				TimeoutSecs: 600, RequestedAt: time.Now(), ExpiresAt: time.Now().Add(10 * time.Minute),
			}))

			require.Equal(t, 1, s.fire(t, store.TimerEventTimeout))

			ended, err := s.queries.GetRun(ctx, runID)
			require.NoError(t, err)
			if finished {
				assert.Equal(t, domain.RunStateCompleted, ended.Status)
				return
			}
			assert.Equal(t, domain.RunStateTimedOut, ended.Status)
			assert.Equal(t, "event trigger timed out", ended.Error)
		})
	}

	for _, from := range []domain.RunStateName{domain.RunStateQueued, domain.RunStateRunning, domain.RunStateWaiting} {
		t.Run("RUNS-127 RUNS-128 RUNS-129 a "+string(from)+" run past its run timeout ends timed_out", func(t *testing.T) {
			s := newTimerStack(t)
			run := s.run(t, domain.PipelineStep{StepRef: "work", StepType: domain.PipelineStepTypeJob})
			runID := s.step(t, run.ID, "work").JobRunID
			_, err := s.db.Pool.Exec(ctx,
				`INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('run_deadline', $1, $2, now())`,
				runID, s.project)
			require.NoError(t, err)
			if from != domain.RunStateQueued {
				require.NoError(t, s.queries.UpdateRunStatus(ctx, runID, domain.RunStateQueued, domain.RunStateRunning, map[string]any{"started_at": time.Now()}))
			}
			if from == domain.RunStateWaiting {
				require.NoError(t, s.queries.UpdateRunStatus(ctx, runID, domain.RunStateRunning, from, nil))
			}

			require.Equal(t, 1, s.fire(t, store.TimerRunDeadline))

			ended, err := s.queries.GetRun(ctx, runID)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateTimedOut, ended.Status)
			assert.Equal(t, "run timeout exceeded", ended.Error)
			assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "work").Status)
		})
	}

	t.Run("RUNS-127 runs past their run timeout end in a fixed number of round trips", func(t *testing.T) {
		trips := func(count int) int64 {
			s := newTimerStack(t)
			counter := &testutil.RoundTrips{ScopedOnly: true}
			pool, err := s.db.TracedPool(ctx, counter)
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			job, err := s.queries.GetJob(ctx, s.jobID)
			require.NoError(t, err)
			status := domain.RunStateRunning
			ids := make([]string, count)
			for i := range ids {
				ids[i] = testutil.MustCreateRun(t, ctx, s.queries, job, &testutil.RunOpts{Status: &status}).ID
			}
			_, err = s.db.Pool.Exec(ctx, `
				INSERT INTO timers (kind, subject_id, project_id, fire_at)
				SELECT 'run_deadline', id, $2, now() FROM unnest($1::text[]) AS id`, ids, s.project)
			require.NoError(t, err)
			driver := pipelines.NewTimerDriver(store.New(pool), s.callback, "", slog.New(slog.DiscardHandler))

			taken, err := driver.FireDue(counter.Scope(ctx))

			require.NoError(t, err)
			require.Equal(t, count, taken)
			var timedOut int
			require.NoError(t, s.db.Pool.QueryRow(ctx,
				`SELECT count(*) FROM runs WHERE id = ANY($1::uuid[]) AND state = 'timed_out'`, ids).Scan(&timedOut))
			require.Equal(t, count, timedOut)
			return counter.Count()
		}

		assert.Equal(t, trips(6), trips(40))
	})

	t.Run("RUNS-127 a run claimed while its timeout fires still times out", func(t *testing.T) {
		s := newTimerStack(t)
		job, err := s.queries.GetJob(ctx, s.jobID)
		require.NoError(t, err)
		status := domain.RunStateQueued
		id := testutil.MustCreateRun(t, ctx, s.queries, job, &testutil.RunOpts{Status: &status}).ID
		_, err = s.db.Pool.Exec(ctx,
			`INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('run_deadline', $1, $2, now())`, id, s.project)
		require.NoError(t, err)
		claim, err := s.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = claim.Rollback(ctx) }()
		_, err = claim.Exec(ctx, `UPDATE runs SET state = 'running', started_at = now() WHERE id = $1`, id)
		require.NoError(t, err)
		var fired error
		wg := tasks.New(t)
		wg.Go(func() { _, fired = s.driver.FireDue(ctx) })
		require.Eventually(t, func() bool {
			var blocked bool
			err := s.db.Pool.QueryRow(ctx, `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&blocked)
			return err == nil && blocked
		}, 10*time.Second, 10*time.Millisecond)
		require.NoError(t, claim.Commit(ctx))
		wg.Wait()

		require.NoError(t, fired)
		run, err := s.queries.GetRun(ctx, id)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateTimedOut, run.Status)
		assert.Empty(t, s.timers(t)[store.TimerRunDeadline])
	})

	t.Run("PIPE-196 a second firing for a sleep that ended releases nothing", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t,
			domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600},
			domain.PipelineStep{StepRef: "other", StepType: domain.PipelineStepTypeJob},
			domain.PipelineStep{StepRef: "join", StepType: domain.PipelineStepTypeJob, DependsOn: []string{"nap", "other"}},
		)
		require.Equal(t, 1, s.fire(t, store.TimerSleep))
		finished := s.step(t, run.ID, "nap")
		require.Equal(t, domain.StepCompleted, finished.Status)
		receivedAt := func() (at time.Time) {
			require.NoError(t, s.db.Pool.QueryRow(ctx,
				`SELECT received_at FROM event_triggers WHERE pipeline_run_id = $1`, run.ID).Scan(&at))
			return at
		}
		firstReceived := receivedAt()

		_, err := s.db.Pool.Exec(ctx,
			`INSERT INTO timers (kind, subject_id, project_id, fire_at)
			 SELECT 'sleep', id, project_id, now() FROM event_triggers WHERE pipeline_run_id = $1`, run.ID)
		require.NoError(t, err)
		require.Equal(t, 1, s.fire(t, store.TimerSleep))

		assert.Equal(t, finished.FinishedAt, s.step(t, run.ID, "nap").FinishedAt)
		assert.Equal(t, firstReceived, receivedAt(), "the wait ends once")
		join := s.step(t, run.ID, "join")
		assert.Equal(t, 1, join.DepsCompleted, "one finished parent counts once")
		assert.Empty(t, join.JobRunID)
	})

	t.Run("PIPE-196 a firing that cannot be applied is delayed and the rest of its batch fires", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600})
		// A run id that is not a uuid makes the run lookup fail every time.
		_, err := s.db.Pool.Exec(ctx,
			`INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('run_deadline', 'broken', $1, now())`, s.project)
		require.NoError(t, err)

		require.Equal(t, 2, s.fire(t, store.TimerSleep, store.TimerRunDeadline))

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "nap").Status)
		var attempts int
		var delay float64
		var cause string
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT attempts, extract(epoch FROM fire_at - now())::float8, last_error FROM timers WHERE subject_id = 'broken'`).
			Scan(&attempts, &delay, &cause))
		assert.Equal(t, 1, attempts)
		assert.InDelta(t, 1, delay, 0.9)
		assert.NotEmpty(t, cause)
	})

	t.Run("PIPE-252 one broken timer costs its batch a few transactions, not one for each timer", func(t *testing.T) {
		s := newTimerStack(t)
		counter := &testutil.RoundTrips{ScopedOnly: true}
		pool, err := s.db.TracedPool(ctx, counter)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		job, err := s.queries.GetJob(ctx, s.jobID)
		require.NoError(t, err)
		const good = 127
		status := domain.RunStateRunning
		ids := make([]string, good)
		for i := range ids {
			ids[i] = testutil.MustCreateRun(t, ctx, s.queries, job, &testutil.RunOpts{Status: &status}).ID
		}
		_, err = s.db.Pool.Exec(ctx, `
			INSERT INTO timers (kind, subject_id, project_id, fire_at)
			SELECT 'run_deadline', id, $2, now() FROM unnest($1::text[]) AS id`, append([]string{"broken"}, ids...), s.project)
		require.NoError(t, err)
		driver := pipelines.NewTimerDriver(store.New(pool), s.callback, "", slog.New(slog.DiscardHandler))

		started := time.Now()
		taken, err := driver.FireDue(counter.Scope(ctx))

		require.NoError(t, err)
		t.Logf("%d timers, one broken: %d commits, %d round trips, %s", good+1, counter.Commits(), counter.Count(), time.Since(started))
		assert.Equal(t, good+1, taken)
		var timedOut int
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM runs WHERE id = ANY($1::uuid[]) AND state = 'timed_out'`, ids).Scan(&timedOut))
		assert.Equal(t, good, timedOut, "every good timer fired")
		assert.Equal(t, 1, s.attempts(t, store.TimerRunDeadline, "broken"))
		assert.LessOrEqual(t, counter.Commits(), int64(8), "halving 128 timers isolates the broken one in seven good halves")
	})

	t.Run("PIPE-194 a sleep whose dependent cannot start stays asleep and fires again", func(t *testing.T) {
		s := newTimerStack(t)
		blocked := testutil.MustCreateJob(t, ctx, s.queries, &testutil.JobOpts{ProjectID: &s.project}).ID
		run := s.run(t,
			domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 3600},
			domain.PipelineStep{StepRef: "next", StepType: domain.PipelineStepTypeJob, JobID: blocked, DependsOn: []string{"nap"}},
		)
		allow := s.refuseRunsOf(t, blocked)

		require.Equal(t, 1, s.fire(t, store.TimerSleep))

		assert.Equal(t, domain.StepWaiting, s.step(t, run.ID, "nap").Status, "the sleep rolled back with its dependent")
		require.Len(t, s.timers(t)[store.TimerSleep], 1, "the timer is kept for another attempt")

		allow()
		require.Equal(t, 1, s.fire(t, store.TimerSleep))

		assert.Equal(t, domain.StepCompleted, s.step(t, run.ID, "nap").Status)
		next := s.step(t, run.ID, "next")
		assert.Equal(t, domain.StepRunning, next.Status)
		assert.Equal(t, 1, s.jobRuns(t, next.ID))
		assert.Empty(t, s.timers(t)[store.TimerSleep])
	})

	t.Run("APPR-029 an approve that races the expiry has one winner", func(t *testing.T) {
		s := newTimerStack(t)
		callback := pipelines.NewStepCallback(s.queries, s.engine, slog.New(slog.DiscardHandler))
		for range 8 {
			run := s.run(t, domain.PipelineStep{
				StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
				ApprovalTimeoutSecs: 600, ApprovalApprovers: []string{"user:reviewer"},
			})
			_, err := s.db.Pool.Exec(ctx, `UPDATE timers SET fire_at = now() WHERE kind = 'approval_timeout'`)
			require.NoError(t, err)
			wg := tasks.New(t)
			wg.Go(func() { _ = callback.ApproveStep(ctx, run.ID, "ok", "user:reviewer") })
			wg.Go(func() {
				_, err := s.driver.FireDue(ctx)
				assert.NoError(t, err)
			})
			wg.Wait()

			step := s.step(t, run.ID, "ok")
			approval, err := s.queries.GetPipelineStepApprovalByStepRunID(ctx, step.ID)
			require.NoError(t, err)
			require.NotNil(t, approval)
			switch approval.Status {
			case domain.ApprovalStatusApproved:
				assert.Equal(t, domain.StepCompleted, step.Status)
				assert.Equal(t, domain.WfStatusCompleted, s.status(t, run.ID))
			default:
				assert.Equal(t, "timed_out", approval.Status)
				assert.Equal(t, domain.StepFailed, step.Status)
				assert.Equal(t, domain.WfStatusFailed, s.status(t, run.ID))
			}
		}
	})

	// A person's approval locks the pipeline run and then the approval, so a
	// timer that locked them the other way round would deadlock with it.
	t.Run("APPR-029 an expiry takes the pipeline run before its approval", func(t *testing.T) {
		s := newTimerStack(t)
		run := s.run(t, domain.PipelineStep{
			StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
			ApprovalTimeoutSecs: 600, ApprovalApprovers: []string{"user:reviewer"},
		})
		holder, err := s.db.Pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = holder.Rollback(ctx) }()
		_, err = holder.Exec(ctx, `SELECT 1 FROM pipeline_runs WHERE id = $1 FOR NO KEY UPDATE`, run.ID)
		require.NoError(t, err)

		wg := tasks.New(t)
		wg.Go(func() { assert.Equal(t, 1, s.fire(t, store.TimerApprovalTimeout)) })
		require.Eventually(t, func() bool {
			var waiting bool
			err := s.db.Pool.QueryRow(ctx, `
				SELECT EXISTS (SELECT 1 FROM pg_stat_activity
				WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
			return err == nil && waiting
		}, 10*time.Second, 10*time.Millisecond, "the expiry waits for the pipeline run")

		_, err = holder.Exec(ctx,
			`SELECT 1 FROM pipeline_step_approvals WHERE pipeline_run_id = $1 FOR UPDATE NOWAIT`, run.ID)
		assert.NoError(t, err, "the waiting expiry holds no approval")
		require.NoError(t, holder.Rollback(ctx))
		wg.Wait()

		assert.Equal(t, domain.StepFailed, s.step(t, run.ID, "ok").Status)
	})

	t.Run("APPR-041 firing the timer of a rejected approval changes nothing", func(t *testing.T) {
		s := newTimerStack(t)
		require.NoError(t, s.queries.CreateNotificationChannel(ctx, &domain.NotificationChannel{
			ProjectID: s.project, ChannelType: "webhook", Name: "ops",
			Config: []byte(`{"url":"https://example.com/hook"}`), Enabled: true,
		}))
		run := s.run(t, domain.PipelineStep{
			StepRef: "ok", StepType: domain.PipelineStepTypeApproval,
			ApprovalTimeoutSecs: 600, ApprovalApprovers: []string{"user:reviewer"},
		})
		require.NoError(t, s.callback.SkipStep(ctx, run.ID, "ok", "not needed", "user:reviewer"))
		decided := s.approvalRow(t, run.ID)
		require.Equal(t, domain.ApprovalStatusRejected, decided.status)
		step := s.step(t, run.ID, "ok")
		status := s.status(t, run.ID)

		require.Equal(t, 1, s.fire(t, store.TimerApprovalTimeout), "the timer outlives the decision")

		assert.Equal(t, decided, s.approvalRow(t, run.ID), "the decision stands")
		assert.Equal(t, step, s.step(t, run.ID, "ok"))
		assert.Equal(t, status, s.status(t, run.ID))
		var expired int
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT count(*) FROM notification_deliveries WHERE project_id = $1 AND event_type = $2`,
			s.project, domain.NotificationEventApprovalExpired).Scan(&expired))
		assert.Zero(t, expired, "no expired notice")
		assert.Empty(t, s.timers(t)[store.TimerApprovalTimeout])
	})

	t.Run("RUNS-233 a run timed out by its timer cancels every unfinished run below it", func(t *testing.T) {
		s := newTimerStack(t)
		job, err := s.queries.GetJob(ctx, s.jobID)
		require.NoError(t, err)
		create := func(status domain.RunStateName, parentID string) string {
			return testutil.MustCreateRun(t, ctx, s.queries, job, &testutil.RunOpts{Status: &status, ParentRunID: &parentID}).ID
		}
		parent := create(domain.RunStateRunning, "")
		child := create(domain.RunStateQueued, parent)
		finishedChild := create(domain.RunStateCompleted, parent)
		underFinished := create(domain.RunStateRunning, finishedChild)
		grandchild := create(domain.RunStateRunning, child)
		unrelated := create(domain.RunStateRunning, "")
		_, err = s.db.Pool.Exec(ctx,
			`INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('run_deadline', $1, $2, now())`, parent, s.project)
		require.NoError(t, err)

		require.Equal(t, 1, s.fire(t, store.TimerRunDeadline))

		for id, want := range map[string]domain.RunStateName{
			parent:        domain.RunStateTimedOut,
			child:         domain.RunStateCanceled,
			grandchild:    domain.RunStateCanceled,
			underFinished: domain.RunStateCanceled,
			finishedChild: domain.RunStateCompleted,
			unrelated:     domain.RunStateRunning,
		} {
			got, err := s.queries.GetRun(ctx, id)
			require.NoError(t, err)
			assert.Equal(t, want, got.Status, "run %s", id)
			if want == domain.RunStateCanceled {
				assert.Equal(t, "parent run timed out", got.Error)
			}
		}
	})

	// The executor charges a run it times out itself. Both it and the timer watch
	// the same deadline, so the timer charges the same running run when it is first.
	for _, tc := range []struct {
		from  domain.RunStateName
		mode  domain.ExecutionMode
		costs int
	}{
		{domain.RunStateRunning, domain.ExecutionModeHTTP, 1},
		{domain.RunStateRunning, domain.ExecutionModeWorker, 1},
		{domain.RunStateQueued, domain.ExecutionModeHTTP, 0},
	} {
		t.Run("RUNS-146 a "+string(tc.from)+" "+string(tc.mode)+" run timed out by its timer records its cost "+strconv.Itoa(tc.costs)+" times", func(t *testing.T) {
			s := newTimerStack(t)
			job, err := s.queries.GetJob(ctx, s.jobID)
			require.NoError(t, err)
			seeded := testutil.BuildRun(job, &testutil.RunOpts{Status: &tc.from})
			seeded.ExecutionMode = tc.mode
			require.NoError(t, s.queries.CreateRun(ctx, seeded))
			id := seeded.ID
			if tc.from == domain.RunStateRunning {
				testutil.MustRecordCall(t, ctx, s.queries, seeded)
			}
			_, err = s.db.Pool.Exec(ctx,
				`INSERT INTO timers (kind, subject_id, project_id, fire_at) VALUES ('run_deadline', $1, $2, now())`, id, s.project)
			require.NoError(t, err)

			require.Equal(t, 1, s.fire(t, store.TimerRunDeadline))

			ended, err := s.queries.GetRun(ctx, id)
			require.NoError(t, err)
			require.Equal(t, domain.RunStateTimedOut, ended.Status)
			require.Equal(t, tc.mode, ended.ExecutionMode)
			var recorded, owed int
			require.NoError(t, s.db.Pool.QueryRow(ctx, `
				SELECT (SELECT count(*) FROM billing_cost_events WHERE run_id = $1)::int,
				       (SELECT count(*) FROM run_cost_owed WHERE run_id = $1)::int`, id).Scan(&recorded, &owed))
			assert.Equal(t, tc.costs, recorded+owed, "one ledger row or one debt for the sweep")
		})
	}

	t.Run("DUR-007 the leader sleeps until a timer is due and wakes for a sooner one", func(t *testing.T) {
		s := newTimerStack(t)
		runCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			s.driver.Run(runCtx)
		}()
		defer func() {
			cancel()
			<-done
		}()

		run := s.run(t, domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 2})

		require.Eventually(t, func() bool { return s.step(t, run.ID, "nap").Status == domain.StepCompleted },
			10*time.Second, 20*time.Millisecond)
		var lag float64
		require.NoError(t, s.db.Pool.QueryRow(ctx,
			`SELECT extract(epoch FROM s.finished_at - t.expires_at)::float8
			 FROM pipeline_step_runs s JOIN event_triggers t ON t.pipeline_step_run_id = s.id
			 WHERE s.pipeline_run_id = $1`, run.ID).Scan(&lag))
		assert.Less(t, lag, 0.5)
		assert.Greater(t, lag, -0.05, "a timer never fires early")
	})

	t.Run("DUR-007 the server wakes the leader after a timer due soon commits", func(t *testing.T) {
		s := newTimerStack(t)
		session, leader, err := store.LeadTimers(ctx, s.db.Pool.Config().ConnString())
		require.NoError(t, err)
		require.True(t, leader)
		defer func() { require.NoError(t, session.Close(ctx)) }()

		second, leads, err := store.LeadTimers(ctx, s.db.Pool.Config().ConnString())
		require.NoError(t, err)
		assert.False(t, leads, "one session leads at a time")
		assert.Nil(t, second)

		// The writing transaction sends no NOTIFY: that would make every such commit
		// wait on one database-wide lock.
		s.run(t, domain.PipelineStep{StepRef: "nap", StepType: domain.PipelineStepTypeSleep, SleepDurationSecs: 1})
		start := time.Now()
		require.NoError(t, session.Wait(ctx, 500*time.Millisecond))
		assert.GreaterOrEqual(t, time.Since(start), 500*time.Millisecond)

		waking := testutil.WakingPool(t, s.db.Pool.Config().ConnString())
		_, err = waking.Exec(ctx, `INSERT INTO timers (kind, subject_id, project_id, fire_at)
			VALUES ('run_deadline', $1, $2, now() + interval '1 second')`, testutil.ID("soon"), s.project)
		require.NoError(t, err)
		start = time.Now()
		require.NoError(t, session.Wait(ctx, 5*time.Second))
		assert.Less(t, time.Since(start), time.Second)
	})

	t.Run("TRIG-034 a leader whose server session ended stops leading and a standby takes over", func(t *testing.T) {
		s := newTimerStack(t)
		url := s.db.Pool.Config().ConnString()
		session, leader, err := store.LeadTimers(ctx, url)
		require.NoError(t, err)
		require.True(t, leader)
		defer func() { _ = session.Close(ctx) }()

		_, err = s.db.Pool.Exec(ctx,
			`SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'strait-timers' AND datname = current_database() AND pid <> pg_backend_pid()`)
		require.NoError(t, err)

		require.Error(t, session.Wait(ctx, 2*time.Second), "the leader sees its session gone")
		require.Eventually(t, func() bool {
			standby, leads, err := store.LeadTimers(ctx, url)
			if err == nil && leads {
				_ = standby.Close(ctx)
			}
			return err == nil && leads
		}, 5*time.Second, 50*time.Millisecond, "the lock went with the session")
	})
}
