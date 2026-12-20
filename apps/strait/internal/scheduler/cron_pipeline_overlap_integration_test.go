//go:build integration

package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/pipelines"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// pipelineSchedule fires the schedule of one pipeline with the real engine.
type pipelineSchedule struct {
	trigCronFixture
	wf       *domain.Pipeline
	engine   *pipelines.PipelineEngine
	callback *pipelines.StepCallback
}

func newPipelineSchedule(t *testing.T, ctx context.Context, policy domain.CronOverlapPolicy) pipelineSchedule {
	t.Helper()
	f := newTrigCronFixture(t, ctx)
	wf := f.cronPipeline(t, ctx)
	require.NoError(t, testutil.AddPipelineStep(ctx, f.st, &domain.PipelineStep{PipelineID: wf.ID, StepRef: "a", JobID: f.job.ID}))
	wf.CronOverlapPolicy = policy
	_, err := f.pool.Exec(ctx, `UPDATE pipelines SET cron_overlap_policy = $2 WHERE id = $1`, wf.ID, policy)
	require.NoError(t, err)
	engine := pipelines.NewPipelineEngine(f.st, f.pq, slog.New(slog.DiscardHandler))
	return pipelineSchedule{
		trigCronFixture: f, wf: wf, engine: engine,
		callback: pipelines.NewStepCallback(f.st, engine, slog.New(slog.DiscardHandler)),
	}
}

func (p pipelineSchedule) fire(ctx context.Context, at time.Time) bool {
	if _, err := p.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $2 WHERE id = $1`, p.wf.ID, at); err != nil {
		return false
	}
	cs := NewCronScheduler(p.st, p.pq, p.engine).WithPipelineCallback(p.callback)
	return cs.startCronPipelineRun(ctx, *p.wf, cronFire{scheduledAt: at}, at)
}

func (p pipelineSchedule) status(t *testing.T, ctx context.Context, at time.Time) domain.PipelineRunStatus {
	t.Helper()
	var status domain.PipelineRunStatus
	require.NoError(t, p.pool.QueryRow(ctx, `SELECT state FROM runs WHERE kind = 'pipeline' AND definition_id = $1 AND tags ->> 'cron_fire_key' = $2`,
		p.wf.ID, cronFireKey(p.wf.ID, at)).Scan(&status))
	return status
}

func TestTRIG032_PipelineScheduleOverlap(t *testing.T) {
	ctx := context.Background()
	first := time.Now().UTC().Truncate(time.Minute).Add(-3 * time.Minute)
	second := first.Add(time.Minute)

	t.Run("TRIG-032 allow lets both runs go on", func(t *testing.T) {
		p := newPipelineSchedule(t, ctx, domain.OverlapPolicyAllow)
		require.True(t, p.fire(ctx, first))
		require.True(t, p.fire(ctx, second))
		assert.Equal(t, domain.WfStatusRunning, p.status(t, ctx, first))
		assert.Equal(t, domain.WfStatusRunning, p.status(t, ctx, second))
	})

	t.Run("TRIG-032 skip starts no run while one is open", func(t *testing.T) {
		p := newPipelineSchedule(t, ctx, domain.OverlapPolicySkip)
		require.True(t, p.fire(ctx, first))
		require.True(t, p.fire(ctx, second), "a skipped time is decided")
		assert.Equal(t, 1, p.pipelineRuns(t, ctx, p.wf.ID))
	})

	t.Run("TRIG-032 cancel_running replaces the open run and its step runs", func(t *testing.T) {
		p := newPipelineSchedule(t, ctx, domain.OverlapPolicyCancelRunning)
		require.True(t, p.fire(ctx, first))
		require.True(t, p.fire(ctx, second))
		assert.Equal(t, domain.WfStatusCanceled, p.status(t, ctx, first))
		assert.Equal(t, domain.WfStatusRunning, p.status(t, ctx, second))
		assert.Equal(t, 1, p.activeRuns(t, ctx), "the job run of the replaced pipeline run is canceled too")
	})

	t.Run("TRIG-032 a fire that stopped before the cancel is finished by the next scheduler, and cancels no newer run", func(t *testing.T) {
		p := newPipelineSchedule(t, ctx, domain.OverlapPolicyAllow)
		require.True(t, p.fire(ctx, first))
		// The scheduler that held the claim made the run and then stopped.
		claimed, err := p.st.TryAcquireCronFire(ctx, p.wf.ProjectID, cronFireKey(p.wf.ID, second), cronStartLease)
		require.NoError(t, err)
		require.True(t, claimed)
		_, err = p.engine.TriggerPipeline(ctx, p.wf.ID, p.wf.ProjectID, nil, domain.TriggerCron, nil,
			cronPipelineTags(cronFireKey(p.wf.ID, second), cronFire{scheduledAt: second}))
		require.NoError(t, err)
		third := second.Add(time.Minute)
		require.True(t, p.fire(ctx, third))

		p.wf.CronOverlapPolicy = domain.OverlapPolicyCancelRunning
		require.True(t, p.fire(ctx, second))
		assert.Equal(t, domain.WfStatusCanceled, p.status(t, ctx, first))
		assert.Equal(t, domain.WfStatusRunning, p.status(t, ctx, second))
		assert.Equal(t, domain.WfStatusRunning, p.status(t, ctx, third))
	})

	t.Run("TRIG-048 two schedulers at once make one run for a time", func(t *testing.T) {
		p := newPipelineSchedule(t, ctx, domain.OverlapPolicyCancelRunning)
		group := tasks.New(t)
		for range 2 {
			group.Go(func() { p.fire(ctx, first) })
		}
		group.Wait()
		assert.Equal(t, 1, p.pipelineRuns(t, ctx, p.wf.ID))
		assert.Equal(t, domain.WfStatusRunning, p.status(t, ctx, first))
	})

	t.Run("PROJ-037 TRIG-032 the times of an archived environment pass without a run", func(t *testing.T) {
		p := newPipelineSchedule(t, ctx, domain.OverlapPolicyAllow)
		scope := testutil.AccessProjectScope(p.wf.ProjectID)
		env := &domain.Environment{Name: "old", Slug: "old"}
		require.NoError(t, p.st.CreateEnvironment(ctx, scope, env))
		_, err := p.pool.Exec(ctx, `UPDATE jobs SET environment_id = $2 WHERE id = $1`, p.job.ID, env.ID)
		require.NoError(t, err)
		_, err = p.st.ArchiveEnvironment(ctx, scope, env.ID)
		require.NoError(t, err)

		require.True(t, p.fire(ctx, first), "the time is decided, so it is not replayed later")
		assert.Zero(t, p.pipelineRuns(t, ctx, p.wf.ID))

		_, err = p.st.UnarchiveEnvironment(ctx, scope, env.ID)
		require.NoError(t, err)
		require.True(t, p.fire(ctx, first))
		assert.Zero(t, p.pipelineRuns(t, ctx, p.wf.ID))
		require.True(t, p.fire(ctx, second))
		assert.Equal(t, 1, p.pipelineRuns(t, ctx, p.wf.ID))
	})
}

func TestTRIG031_PipelineCatchUpRunSaysWhatItStandsFor(t *testing.T) {
	ctx := context.Background()
	t.Run("TRIG-031 a catch-up run of a pipeline records its source, its scheduled time and that it was missed", func(t *testing.T) {
		p := newPipelineSchedule(t, ctx, domain.OverlapPolicyAllow)
		at := time.Now().UTC().Truncate(time.Minute).Add(-5 * time.Minute)
		_, err := p.pool.Exec(ctx, `UPDATE pipelines SET cron = $2, updated_at = now() - interval '9 hours' WHERE id = $1`,
			p.wf.ID, fmt.Sprintf("%d * * * *", at.Minute()))
		require.NoError(t, err)
		// No leader looked at the hourly schedule for a while: several times are missed and one run stands for them.
		p.makeDue(t, ctx, p.wf.ID, at.Add(-3*time.Hour))
		cs := NewCronScheduler(p.st, p.pq, p.engine).WithPipelineCallback(p.callback)
		fireDue(t, cs)
		fireDue(t, cs)

		require.Equal(t, 1, p.pipelineRuns(t, ctx, p.wf.ID))
		var triggeredBy, scheduledAt, catchUp string
		require.NoError(t, p.pool.QueryRow(ctx, `
			SELECT triggered_by, tags ->> 'cron_scheduled_at', COALESCE(tags ->> 'cron_catch_up', '') FROM runs WHERE kind = 'pipeline' AND definition_id = $1`,
			p.wf.ID).Scan(&triggeredBy, &scheduledAt, &catchUp))
		assert.Equal(t, domain.TriggerCron, triggeredBy)
		assert.Equal(t, at.Format(time.RFC3339), scheduledAt)
		assert.Equal(t, "true", catchUp)
	})
}
