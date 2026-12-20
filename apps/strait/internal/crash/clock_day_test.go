//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// day is the jump of TestEngineClockDayAhead.
const day = 24 * time.Hour

// deletedProject adds a project soft-deleted ago before now, on the database
// clock.
func deletedProject(ctx context.Context, t *testing.T, s *Stack, ago time.Duration) string {
	t.Helper()
	id := uuid.NewString()
	require.NoError(t, store.New(s.DB).CreateProject(ctx, &domain.Project{ID: id, Name: id}))
	_, err := s.DB.Exec(ctx, `UPDATE projects SET deleted_at = now() - make_interval(secs => $2) WHERE id = $1`, id, ago.Seconds())
	require.NoError(t, err)
	return id
}

// finishedPipeline runs a pipeline to the end and moves it ago into the past, with the job runs of its
// steps, which are deleted before it.
func finishedPipeline(ctx context.Context, t *testing.T, s *Stack, pipelineID, key string, ago time.Duration) string {
	t.Helper()
	id, err := s.TriggerPipeline(ctx, pipelineID, key)
	require.NoError(t, err)
	done, err := s.WaitPipeline(ctx, id, func(p PipelineRunState) bool { return p.Status.IsTerminal() })
	require.NoError(t, err)
	require.Equal(t, domain.WfStatusCompleted, done.Status, "pipeline run %s", key)
	_, err = s.DB.Exec(ctx, `
		UPDATE runs SET created_at = created_at - make_interval(secs => $2),
		       started_at = started_at - make_interval(secs => $2),
		       finished_at = finished_at - make_interval(secs => $2)
		WHERE id = $1 OR id IN (SELECT job_run_id FROM pipeline_step_runs WHERE pipeline_run_id = $1)`, id, ago.Seconds())
	require.NoError(t, err)
	return id
}

// dayBudget gives a job a blocking budget for the day.
func dayBudget(ctx context.Context, t *testing.T, s *Stack, jobID string, limit int64) {
	t.Helper()
	scope, err := store.NewProjectScope(s.ProjectID())
	require.NoError(t, err)
	_, err = store.New(s.DB).UpsertCostBudget(ctx, scope, domain.CostBudget{
		Scope: domain.CostBudgetJob, ScopeID: jobID, Period: domain.CostPeriodDay,
		LimitMicroUSD: limit, OnBreach: domain.CostBudgetBlock,
	})
	require.NoError(t, err)
}

// TestEngineClockDayAhead starts every engine process with its wall clock a day
// ahead of Postgres and checks that what a day decides still follows the
// database: cron fires and execution windows, the day of a cost budget and of a
// cost, and every retention window. Each retention check pairs a row that is due
// on the database clock, which shows the pass ran, with one that only the
// process clock calls due, which must survive.
func TestEngineClockDayAhead(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	// A window pinned to tomorrow's weekday must stay closed for the whole test.
	if midnight := time.Now().UTC().Truncate(day).Add(day); time.Until(midnight) < 10*time.Minute {
		require.NoError(t, waitUntil(ctx, midnight.Add(time.Second)))
	}
	env := maps.Clone(clockLeaseEnv)
	s, clocks := clockStackWith(ctx, t, env)

	keptJob, err := s.CreateJob(ctx, JobSpec{Name: "day-ahead-retention"})
	require.NoError(t, err)
	young, err := sweepFinishedRun(ctx, s, keptJob, "day-young")
	require.NoError(t, err)
	old, err := sweepFinishedRun(ctx, s, keptJob, "day-old")
	require.NoError(t, err)
	pipeline, err := s.CreatePipeline(ctx, PipelineSpec{Name: "day-ahead-pipeline"})
	require.NoError(t, err)
	youngPipeline := finishedPipeline(ctx, t, s, pipeline.ID, "day-young", 12*time.Hour)
	oldPipeline := finishedPipeline(ctx, t, s, pipeline.ID, "day-old", 36*time.Hour)
	youngProject := deletedProject(ctx, t, s, domain.ProjectReviveWindow-12*time.Hour)
	oldProject := deletedProject(ctx, t, s, domain.ProjectReviveWindow+12*time.Hour)
	require.NoError(t, sweepShortestRetention(ctx, s))
	require.NoError(t, sweepAgeRun(ctx, s, young, 12*time.Hour))
	// An idempotency key window would keep the run whatever retention decides.
	_, err = s.DB.Exec(ctx, `UPDATE runs SET idempotency_key = NULL WHERE id = $1`, young)
	require.NoError(t, err)
	require.NoError(t, sweepAgeRun(ctx, s, old, 36*time.Hour))

	spentEP, openEP := s.NewEndpoint(EndpointConfig{}), s.NewEndpoint(EndpointConfig{})
	spentJob, err := s.CreateJobWith(ctx, JobSpec{Name: "day-ahead-spent"}, JobOptions{EndpointURL: spentEP.URL()})
	require.NoError(t, err)
	openJob, err := s.CreateJobWith(ctx, JobSpec{Name: "day-ahead-open"}, JobOptions{EndpointURL: openEP.URL()})
	require.NoError(t, err)
	dayBudget(ctx, t, s, spentJob, 1_000)
	dayBudget(ctx, t, s, openJob, 1_000_000)
	_, err = s.DB.Exec(ctx, `
		INSERT INTO billing_cost_events (idempotency_key, org_id, project_id, period_date, dispatch_mode, compute_cost_microusd, job_id)
		VALUES ($1, '', $2, (now() AT TIME ZONE 'UTC')::date, 'http', 5000, $3)`,
		"day-ahead-spent-today", s.ProjectID(), spentJob)
	require.NoError(t, err)

	// A job whose calls are due later today, and one whose execution window
	// opens only tomorrow, which is today to a process a day ahead.
	var later time.Time
	require.NoError(t, s.DB.QueryRow(ctx, `SELECT now() + interval '3 hours'`).Scan(&later))
	later = later.UTC()
	tomorrow := time.Now().UTC().Add(day)
	futureEP := s.NewEndpoint(EndpointConfig{})
	delayedJob, err := s.CreateJobWith(ctx, JobSpec{Name: "day-ahead-delayed"}, JobOptions{EndpointURL: futureEP.URL()})
	require.NoError(t, err)
	delayed, err := s.ScheduleRuns(ctx, delayedJob, scheduleSpread("day-delayed", 20, time.Now().Add(12*time.Hour), time.Minute))
	require.NoError(t, err)

	for _, c := range clocks {
		require.NoError(t, c.Set(day))
	}
	// A restart makes every scheduler run its retention passes on the new clock.
	for _, p := range s.Processes() {
		require.NoError(t, p.Restart(ctx))
		require.NoError(t, clocks[p.Name()].WaitApplied(ctx))
	}

	cronJob := func(name, expr string, fields map[string]any) string {
		id, err := s.CreateJobWith(ctx, JobSpec{Name: name, TimeoutSecs: 300}, JobOptions{EndpointURL: futureEP.URL(), Fields: fields})
		require.NoError(t, err)
		_, err = s.CreateSchedule(ctx, id, expr, "")
		require.NoError(t, err)
		return id
	}
	everyMinuteEP := s.NewEndpoint(EndpointConfig{})
	everyMinute, err := s.CreateJobWith(ctx, JobSpec{Name: "day-ahead-minutely"}, JobOptions{EndpointURL: everyMinuteEP.URL()})
	require.NoError(t, err)
	_, err = s.CreateSchedule(ctx, everyMinute, "* * * * *", domain.OverlapPolicyAllow)
	require.NoError(t, err)
	inThreeHours := cronJob("day-ahead-later", fmt.Sprintf("%d %d * * *", later.Minute(), later.Hour()), nil)
	windowed := cronJob("day-ahead-window", "* * * * *", map[string]any{
		"run_window_cron": fmt.Sprintf("* * * * %d", int(tomorrow.Weekday())), "run_ttl_secs": 3600,
	})
	var cronSince time.Time
	require.NoError(t, s.DB.QueryRow(ctx, `SELECT now()`).Scan(&cronSince))

	t.Run("DUR-091 DUR-103 run, pipeline run and project retention keep what only the process clock calls old", func(t *testing.T) {
		require.NoError(t, sweepWaitGone(ctx, s, `SELECT count(*) FROM runs WHERE id = $1`, old), "run retention never ran")
		require.NoError(t, sweepWaitGone(ctx, s, `SELECT count(*) FROM runs WHERE id = $1`, oldPipeline), "pipeline retention never ran")
		require.NoError(t, sweepWaitGone(ctx, s, `SELECT count(*) FROM projects WHERE id = $1`, oldProject), "project purge never ran")
		for what, row := range map[string][2]string{
			"run finished 12 h ago, kept 1 day":                    {`SELECT count(*) FROM runs WHERE id = $1`, young},
			"pipeline run finished 12 h ago, kept 24 h":            {`SELECT count(*) FROM runs WHERE id = $1`, youngPipeline},
			"project deleted 12 h short of the end of its revival": {`SELECT count(*) FROM projects WHERE id = $1`, youngProject},
		} {
			// The pass takes the older row first, so give it time to go on.
			assert.Never(t, func() bool {
				n, err := sweepCountRows(ctx, s, row[0], row[1])
				return err == nil && n != 1
			}, 3*time.Second, 250*time.Millisecond, what)
		}
	})

	t.Run("DUR-091 DUR-103 a day budget spent today still blocks its job", func(t *testing.T) {
		runID, err := s.TriggerRun(ctx, spentJob, "day-spent")
		require.NoError(t, err)
		status, err := s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateDeadLetter, status)
		var reason string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT COALESCE(error, '') FROM runs WHERE id = $1`, runID).Scan(&reason))
		assert.Contains(t, reason, "budget")
		assert.Empty(t, spentEP.Effects(), "calls of a job over its budget")
	})

	t.Run("DUR-091 DUR-103 a cost is dated and counted on the database day", func(t *testing.T) {
		runID, err := s.TriggerRun(ctx, openJob, "day-open")
		require.NoError(t, err)
		status, err := s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateCompleted, status)
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			var off float64
			var today bool
			if !assert.NoError(c, s.DB.QueryRow(ctx, `
				SELECT EXTRACT(EPOCH FROM (now() - created_at))::float8, period_date = (created_at AT TIME ZONE 'UTC')::date
				FROM billing_cost_events WHERE run_id = $1`, runID).Scan(&off, &today)) {
				return
			}
			assert.InDelta(c, 0, off, 120, "seconds between the cost's date and the database clock")
			assert.True(c, today, "period_date is not the day of created_at")
		}, 30*time.Second, 200*time.Millisecond)
	})

	t.Run("DUR-091 DUR-103 runs due later stay scheduled", func(t *testing.T) {
		n, err := sweepCountRows(ctx, s, `SELECT count(*) FROM runs WHERE definition_id = $1 AND state = 'scheduled'`, delayedJob)
		require.NoError(t, err)
		assert.Equal(t, len(delayed), n, "runs due in 12 h that are still scheduled")
	})

	t.Run("DUR-091 DUR-103 cron fires once per database minute, none early, and waits for its window", func(t *testing.T) {
		require.EventuallyWithT(t, func(c *assert.CollectT) {
			for _, job := range []string{everyMinute, windowed} {
				n, err := sweepCountRows(ctx, s, `SELECT count(*) FROM runs WHERE definition_id = $1`, job)
				assert.NoError(c, err)
				assert.Positive(c, n, "cron runs of %s", job)
			}
		}, 2*time.Minute, time.Second)

		var minutes, fired int
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT (EXTRACT(EPOCH FROM date_trunc('minute', now()) - date_trunc('minute', $2::timestamptz)) / 60)::int + 1,
			       (SELECT count(*) FROM runs WHERE definition_id = $1)`, everyMinute, cronSince).Scan(&minutes, &fired))
		assert.LessOrEqual(t, fired, minutes, "every-minute fires in %d database minutes", minutes)

		n, err := sweepCountRows(ctx, s, `SELECT count(*) FROM runs WHERE definition_id = $1`, inThreeHours)
		require.NoError(t, err)
		assert.Zero(t, n, "fires of a schedule due in 3 h")

		opens := time.Now().UTC().Truncate(day).Add(day)
		var state string
		var scheduledAt, expiresAt *time.Time
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT state, scheduled_at, expires_at FROM runs WHERE definition_id = $1 ORDER BY created_at LIMIT 1`, windowed).
			Scan(&state, &scheduledAt, &expiresAt))
		assert.Equal(t, string(domain.RunStateScheduled), state, "a run fired before its window opens")
		require.NotNil(t, scheduledAt, "the run has no opening to wait for")
		require.NotNil(t, expiresAt)
		assert.WithinDuration(t, opens, *scheduledAt, time.Minute, "the window's next opening")
		assert.WithinDuration(t, opens.Add(time.Hour), *expiresAt, time.Minute, "an hour to live from the opening")
		assert.Empty(t, futureEP.Effects(), "calls of runs that are not due")
	})
}
