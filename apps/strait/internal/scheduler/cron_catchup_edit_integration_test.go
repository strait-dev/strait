//go:build integration

package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// dailyAt is a schedule whose time is at, once a day.
func dailyAt(at time.Time) string { return at.Format("4 15") + " * * *" }

// The schedule of a job whose time passed while no leader looked has one catch-up run, whatever else of the job
// was edited meanwhile: only a change of the schedule itself makes the missed time one of an older definition.
func TestIntegration_TRIG029_AnEditThatLeavesTheScheduleAloneKeepsTheCatchUp(t *testing.T) {
	// A daily schedule, whose latest time passed two minutes ago.
	missed := time.Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute)
	type edit func(context.Context, *testing.T, trigCronFixture, store.ProjectScope)
	for _, tc := range []struct {
		name string
		edit edit
		runs int
	}{
		{name: "not edited", runs: 1},
		{name: "TRIG-135 timeout edited after the missed time", runs: 1, edit: func(ctx context.Context, t *testing.T, f trigCronFixture, scope store.ProjectScope) {
			f.job.TimeoutSecs++
			require.NoError(t, f.st.UpdateJob(ctx, scope, f.job))
		}},
		{name: "TRIG-007 cron moved to another missed time", edit: func(ctx context.Context, t *testing.T, f trigCronFixture, scope store.ProjectScope) {
			f.job.Cron = dailyAt(missed.Add(time.Minute))
			require.NoError(t, f.st.UpdateJob(ctx, scope, f.job))
		}},
		{name: "TRIG-007 time zone changed", edit: func(ctx context.Context, t *testing.T, f trigCronFixture, scope store.ProjectScope) {
			f.job.Timezone = "Etc/GMT"
			require.NoError(t, f.st.UpdateJob(ctx, scope, f.job))
		}},
		{name: "TRIG-033 paused and resumed", edit: func(ctx context.Context, t *testing.T, f trigCronFixture, scope store.ProjectScope) {
			require.NoError(t, f.st.PauseJob(ctx, scope, f.job.ID, "maintenance"))
			require.NoError(t, f.st.ResumeJob(ctx, scope, f.job.ID))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			f := newTrigCronFixture(t, ctx)
			scope, err := store.NewProjectScope(f.job.ProjectID)
			require.NoError(t, err)
			f.job.Cron, f.job.Timezone = dailyAt(missed), "UTC"
			require.NoError(t, f.st.UpdateJob(ctx, scope, f.job))
			_, err = f.pool.Exec(ctx, `UPDATE jobs SET updated_at = now() - interval '1 day' WHERE id = $1`, f.job.ID)
			require.NoError(t, err)
			f.makeDue(t, ctx, f.job.ID, missed)
			f.job, err = f.st.GetJob(ctx, f.job.ID)
			require.NoError(t, err)
			if tc.edit != nil {
				tc.edit(ctx, t, f, scope)
			}

			fireDue(t, f.scheduler(ctx, f.pq, time.Now()))
			fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

			assert.Equal(t, tc.runs, f.runsOf(t, ctx, f.job))
		})
	}
}

func TestIntegration_TRIG136_AnEditOfAPipelineThatLeavesItsScheduleAloneKeepsTheCatchUp(t *testing.T) {
	missed := time.Now().UTC().Truncate(time.Minute).Add(-2 * time.Minute)
	for _, tc := range []struct {
		name string
		edit func(*domain.Pipeline)
		runs int
	}{
		{name: "TRIG-136 name and timeout edited after the missed time", runs: 1, edit: func(wf *domain.Pipeline) {
			wf.Name, wf.TimeoutSecs = "renamed", wf.TimeoutSecs+60
		}},
		{name: "TRIG-136 cron moved to another missed time", edit: func(wf *domain.Pipeline) {
			wf.Cron = dailyAt(missed.Add(time.Minute))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			p := newPipelineSchedule(t, ctx, domain.OverlapPolicyAllow)
			_, err := p.pool.Exec(ctx, `UPDATE pipelines SET cron = $2, updated_at = now() - interval '1 day' WHERE id = $1`,
				p.wf.ID, dailyAt(missed))
			require.NoError(t, err)
			p.makeDue(t, ctx, p.wf.ID, missed)
			wf, err := p.st.GetPipeline(ctx, p.wf.ID)
			require.NoError(t, err)
			tc.edit(wf)
			require.NoError(t, p.st.UpdatePipeline(ctx, wf))

			cs := NewCronScheduler(p.st, p.pq, p.engine).WithPipelineCallback(p.callback)
			fireDue(t, cs)
			fireDue(t, cs)

			assert.Equal(t, tc.runs, p.pipelineRuns(t, ctx, p.wf.ID))
		})
	}
}

// hookedCronQueue runs during inside the fire transaction, before the run is written.
type hookedCronQueue struct {
	CronQueue

	during func()
}

func (q hookedCronQueue) CheckRunRoutes(ctx context.Context, tx store.DBTX, runs []*domain.JobRun) error {
	// A route that is not set up rolls the transaction back, and the fire is taken again.
	if err := q.CronQueue.CheckRunRoutes(ctx, tx, runs); err != nil {
		return err
	}
	q.during()
	return nil
}

// waitingForRow reports whether a transaction waits for a row another one holds.
func (f trigCronFixture) waitingForRow(t *testing.T, ctx context.Context) bool {
	t.Helper()
	return f.count(t, ctx, `
		SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event IN ('transactionid', 'tuple')`) > 0
}

func TestIntegration_TRIG137_AnEditOfTheScheduleRacesItsFire(t *testing.T) {
	ctx := t.Context()
	editJob := func(f trigCronFixture, at time.Time) error {
		_, err := f.pool.Exec(ctx, `UPDATE jobs SET cron = $2 WHERE id = $1`, f.job.ID, dailyAt(at.Add(-time.Hour)))
		return err
	}
	waits := func(t *testing.T, f trigCronFixture) {
		t.Helper()
		assert.Eventually(t, func() bool { return f.waitingForRow(t, ctx) }, 10*time.Second, 10*time.Millisecond)
	}
	settled := func(t *testing.T, f trigCronFixture, runs int) {
		t.Helper()
		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))
		assert.Equal(t, runs, f.runsOf(t, ctx, f.job))
		assert.Equal(t, 1, f.count(t, ctx,
			`SELECT count(*) FROM schedules WHERE target_id = $1 AND next_fire_at > now() + interval '1 hour'`, f.job.ID),
			"the row waits for the next time of the new schedule")
	}

	t.Run("TRIG-137 an edit that arrives during the fire leaves the old time its one run", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		at := f.currentMinute(t)
		f.makeDue(t, ctx, f.job.ID, at)
		group := tasks.New(t)
		edited := make(chan error, 1)
		q := hookedCronQueue{CronQueue: f.pq, during: func() {
			group.Go(func() { edited <- editJob(f, at) })
			waits(t, f)
		}}

		fireDue(t, f.scheduler(ctx, q, time.Now()))
		group.Wait()

		require.Len(t, edited, 1, "the fire never reached its run")
		require.NoError(t, <-edited)
		settled(t, f, 1)
	})

	t.Run("TRIG-137 a fire that arrives during the edit fires nothing of the old schedule", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		at := f.currentMinute(t)
		f.makeDue(t, ctx, f.job.ID, at)
		tx, err := f.pool.Begin(ctx)
		require.NoError(t, err)
		defer func() { _ = tx.Rollback(ctx) }()
		_, err = tx.Exec(ctx, `UPDATE jobs SET cron = $2 WHERE id = $1`, f.job.ID, dailyAt(at.Add(-time.Hour)))
		require.NoError(t, err)
		group := tasks.New(t)
		fired := make(chan error, 1)
		group.Go(func() {
			_, err := f.scheduler(ctx, f.pq, time.Now()).FireDue(ctx)
			fired <- err
		})
		waits(t, f)

		require.NoError(t, tx.Commit(ctx))
		group.Wait()

		require.NoError(t, <-fired)
		settled(t, f, 0)
	})
}
