//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

// leaderScope is what the schedule leader reads under.
var leaderScope = store.NewSystemScope("schedule leader")

func dueSchedule(t *testing.T, ctx context.Context, q *store.Queries, targetID string) (store.Schedule, bool) {
	t.Helper()
	due, err := q.TakeDueSchedules(ctx, leaderScope, 100)
	require.NoError(t, err)
	return lo.Find(due.Schedules, func(s store.Schedule) bool { return s.Key.TargetID == targetID })
}

func mustCreateCronJob(t *testing.T, ctx context.Context, q *store.Queries, projectID string) *domain.Job {
	t.Helper()
	job := baseJob(newID(), projectID)
	job.Cron = "*/5 * * * *"
	require.NoError(t, q.CreateJob(ctx, job))
	return job
}

func TestTRIG010_ScheduleFollowsItsJob(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateCronJob(t, ctx, q, newID())
	armed, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok, "a new schedule is due at once, to learn its next time")
	assert.Equal(t, store.ScheduleKindJob, armed.Key.Kind)
	assert.Equal(t, job.ProjectID, armed.ProjectID)
	assert.Nil(t, armed.PendingSince)
	require.NotNil(t, armed.Job)
	assert.Equal(t, job.Cron, armed.Job.Cron)
	assert.False(t, armed.ProjectBlocked)

	// A change that is not the schedule leaves the row where the leader put it.
	later := time.Now().Add(time.Hour)
	require.NoError(t, q.MoveSchedules(ctx, []store.ScheduleMove{{Key: armed.Key, Seen: armed.NextFireAt, Next: later}}))
	job.Name = "renamed"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
	_, ok = dueSchedule(t, ctx, q, job.ID)
	assert.False(t, ok)

	require.NoError(t, q.PauseJob(ctx, scopedProject(job.ProjectID), job.ID, "test"))
	paused, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok, "the schedule of a paused job stays, and the leader refuses its times")
	assert.True(t, paused.Job.Paused)

	require.NoError(t, q.ResumeJob(ctx, scopedProject(job.ProjectID), job.ID))
	resumed, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok)
	assert.True(t, resumed.Watermark().After(armed.Watermark()), "times missed while paused are not replayed")

	job, err := q.GetJob(ctx, job.ID)
	require.NoError(t, err)
	job.Cron = ""
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
	_, ok = dueSchedule(t, ctx, q, job.ID)
	assert.False(t, ok)

	job.Cron = "@hourly"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))
	_, ok = dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok)
	require.NoError(t, q.DeleteJob(ctx, scopedProject(job.ProjectID), job.ID))
	_, ok = dueSchedule(t, ctx, q, job.ID)
	assert.False(t, ok)
}

func TestTRIG014_PipelineScheduleFollowsItsPipeline(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	pipeline := &domain.Pipeline{
		ID: newID(), ProjectID: newID(), Name: "scheduled", Slug: "scheduled-" + newID(),
		Enabled: true, Version: 1, Cron: "@daily", CronTimezone: "Europe/Lisbon",
	}
	require.NoError(t, q.CreatePipeline(ctx, pipeline))

	armed, ok := dueSchedule(t, ctx, q, pipeline.ID)
	require.True(t, ok)
	assert.Equal(t, store.ScheduleKindPipeline, armed.Key.Kind)
	require.NotNil(t, armed.Pipeline)
	assert.Equal(t, "Europe/Lisbon", armed.Pipeline.CronTimezone)

	pipeline.Enabled = false
	require.NoError(t, q.UpdatePipeline(ctx, pipeline))
	disabled, ok := dueSchedule(t, ctx, q, pipeline.ID)
	require.True(t, ok, "the schedule of a disabled pipeline stays, and the leader refuses its times")
	assert.False(t, disabled.Pipeline.Enabled)
}

func TestTRIG008_MoveLeavesARowThatChanged(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateCronJob(t, ctx, q, newID())
	read, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok)

	// The definition changes after the row was read.
	job.Cron = "@hourly"
	require.NoError(t, q.UpdateJob(ctx, scopedProject(job.ProjectID), job))

	pending := read.Watermark()
	require.NoError(t, q.MoveSchedules(ctx, []store.ScheduleMove{{
		Key: read.Key, Seen: read.NextFireAt, Next: time.Now().Add(time.Hour), PendingSince: &pending, Attempts: 3,
	}}))

	rearmed, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok, "a stale move must not hide the new definition")
	assert.Nil(t, rearmed.PendingSince)
	assert.Zero(t, rearmed.Attempts)
}

func TestTRIG029_MovedScheduleKeepsItsWatermark(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	job := mustCreateCronJob(t, ctx, q, newID())
	read, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok)
	watermark := read.Watermark()

	require.NoError(t, q.MoveSchedules(ctx, []store.ScheduleMove{{
		Key: read.Key, Seen: read.NextFireAt, Next: time.Now().Add(-time.Millisecond), PendingSince: &watermark, Attempts: 2,
	}}))

	again, err := q.TakeSchedules(ctx, leaderScope, []store.ScheduleKey{read.Key})
	require.NoError(t, err)
	require.Len(t, again.Schedules, 1)
	assert.True(t, again.Schedules[0].Watermark().Equal(watermark))
	assert.Equal(t, 2, again.Schedules[0].Attempts)
	assert.False(t, again.Now.IsZero(), "the database clock decides what is due")
}

func TestTRIG036_NextScheduleDelayUsesTheDatabaseClock(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	_, found, err := q.NextScheduleDelay(ctx)
	require.NoError(t, err)
	assert.False(t, found)

	job := mustCreateCronJob(t, ctx, q, newID())
	read, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok)
	require.NoError(t, q.MoveSchedules(ctx, []store.ScheduleMove{{
		Key: read.Key, Seen: read.NextFireAt, Next: time.Now().Add(time.Hour),
	}}))

	delay, found, err := q.NextScheduleDelay(ctx)
	require.NoError(t, err)
	require.True(t, found)
	assert.InDelta(t, time.Hour.Seconds(), delay.Seconds(), 60)
}

func TestTRIG019_ProjectTimezoneChangeRechecksSchedules(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	project := &domain.Project{ID: newID(), OrgID: newID(), Name: "tz"}
	require.NoError(t, q.CreateProject(ctx, project))
	job := mustCreateCronJob(t, ctx, q, project.ID)
	read, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok)
	require.NoError(t, q.MoveSchedules(ctx, []store.ScheduleMove{{
		Key: read.Key, Seen: read.NextFireAt, Next: time.Now().Add(time.Hour),
	}}))

	_, err := testDB.Pool.Exec(ctx, `INSERT INTO project_settings (project_id, timezone) VALUES ($1, 'Asia/Kathmandu')`, project.ID)
	require.NoError(t, err)

	rechecked, ok := dueSchedule(t, ctx, q, job.ID)
	require.True(t, ok)
	assert.Equal(t, "Asia/Kathmandu", rechecked.Job.Timezone)
}

func TestTRIG025_ClaimCronFiresTakesOnlyFreeKeys(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	projectID := newID()
	taken, err := q.TryAcquireCronFire(ctx, projectID, "schedule:a", time.Hour)
	require.NoError(t, err)
	require.True(t, taken)

	claimed, err := q.ClaimCronFires(ctx, []store.CronFireClaim{
		{ProjectID: projectID, Key: "schedule:a", TTL: time.Hour},
		{ProjectID: projectID, Key: "schedule:b", TTL: time.Hour},
	})
	require.NoError(t, err)
	assert.Equal(t, map[string]bool{"schedule:b": true}, claimed)

	kept, err := q.CronFireKept(ctx, projectID, "schedule:b", time.Minute)
	require.NoError(t, err)
	assert.True(t, kept)
	kept, err = q.CronFireKept(ctx, projectID, "schedule:b", 2*time.Hour)
	require.NoError(t, err)
	assert.False(t, kept)
}

func TestTRIG043_ScheduleLimitReadsCoverEveryProjectAtOnce(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	limited, unlimited := newID(), newID()
	_, err := testDB.Pool.Exec(ctx,
		`INSERT INTO project_settings (project_id, max_queued_runs, max_running_runs, timezone) VALUES ($1, 5, 2, 'UTC')`, limited)
	require.NoError(t, err)

	limits, err := q.ScheduleProjectLimits(ctx, leaderScope, []string{limited, unlimited})
	require.NoError(t, err)
	require.Contains(t, limits, limited)
	assert.NotContains(t, limits, unlimited)
	assert.Equal(t, 5, limits[limited].MaxQueuedRuns)
	assert.Equal(t, 2, limits[limited].MaxExecutingRuns)

	job := mustCreateJob(t, ctx, q, limited)
	run := mustCreateRun(t, ctx, q, job)

	counts, err := q.CountRunsByProjects(ctx, leaderScope, []string{limited, unlimited})
	require.NoError(t, err)
	assert.Equal(t, 1, counts[limited].Queued)
	assert.Zero(t, counts[unlimited].Queued)

	recent, err := q.CountRunsForJobsSince(ctx, leaderScope, []store.JobWindow{{JobID: job.ID, Window: time.Hour}})
	require.NoError(t, err)
	assert.Equal(t, 1, recent[job.ID])

	active, err := q.CountActiveRunsForJobs(ctx, leaderScope, []string{job.ID}, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, active[job.ID])
	active, err = q.CountActiveRunsForJobs(ctx, leaderScope, []string{job.ID}, []string{run.ID})
	require.NoError(t, err)
	assert.Zero(t, active[job.ID])
}

// The shards partition the projects: a schedule is in the shard of its project,
// the shards share no schedule, and together they hold every due one.
func TestTRIG025_ScheduleShardsAreDisjointAndCoverEveryDueSchedule(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)

	const shards = 3
	projectOf := map[string]string{}
	for range 7 {
		projectID := newID()
		for range 4 {
			job := mustCreateCronJob(t, ctx, q, projectID)
			projectOf[job.ID] = projectID
		}
	}

	shardOf := map[string]int{}
	taken := map[string]int{}
	for shard := range shards {
		err := q.WithTx(ctx, func(txCtx context.Context, _ store.DBTX) error {
			due, err := q.TakeDueScheduleShard(txCtx, leaderScope, 1000, shard, shards)
			require.NoError(t, err)
			for _, s := range due.Schedules {
				taken[s.Key.TargetID]++
				if previous, seen := shardOf[s.ProjectID]; seen {
					assert.Equal(t, previous, shard, "a project is in one shard only")
				}
				shardOf[s.ProjectID] = shard
			}
			// Rolled back, so the next shard sees the same rows unlocked.
			return errRollbackShardProbe
		})
		require.ErrorIs(t, err, errRollbackShardProbe)
	}

	assert.Len(t, taken, len(projectOf), "every due schedule is in a shard")
	for id, n := range taken {
		assert.Equal(t, 1, n, "schedule %s is in one shard only", id)
	}
	assert.Greater(t, len(lo.Uniq(lo.Values(shardOf))), 1, "the projects are spread over more than one shard")

	_, err := q.TakeDueScheduleShard(ctx, leaderScope, 10, 3, shards)
	require.Error(t, err, "a shard outside the count is refused")
	_, err = q.TakeDueScheduleShard(ctx, leaderScope, 10, 0, 0)
	require.Error(t, err)
}

var errRollbackShardProbe = errors.New("roll back the shard probe")
