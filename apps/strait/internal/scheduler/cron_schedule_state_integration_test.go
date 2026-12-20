//go:build integration

package scheduler

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

type trigCronFixture struct {
	pool *pgxpool.Pool
	st   *store.Queries
	pq   *queue.PgQueQueue
	job  *domain.Job
}

func newTrigCronFixture(t *testing.T, ctx context.Context) trigCronFixture {
	t.Helper()
	tdb := cleanSchedulerIntegrationDB(t, ctx)
	st := store.New(tdb.Pool)
	pq := queue.NewPgQueQueue(tdb.Pool, queue.NewPostgresRunWriter(tdb.Pool), queue.PgQueConfig{})

	project := &domain.Project{
		ID:    testutil.ID("cron-state-" + uuid.Must(uuid.NewV7()).String()),
		OrgID: "org-" + uuid.Must(uuid.NewV7()).String(),
		Name:  "cron schedule state",
	}
	require.NoError(t, st.CreateProject(ctx, project))

	job := &domain.Job{
		ID:          uuid.Must(uuid.NewV7()).String(),
		ProjectID:   project.ID,
		Name:        "cron schedule state job",
		Slug:        "cron-state-" + uuid.Must(uuid.NewV7()).String()[:8],
		Cron:        "* * * * *",
		EndpointURL: "https://example.com/cron",
		MaxAttempts: 3,
		TimeoutSecs: 60,
		Enabled:     true,
	}
	require.NoError(t, st.CreateJob(ctx, job))
	return trigCronFixture{pool: tdb.Pool, st: st, pq: pq, job: job}
}

// setOverlapPolicy changes the policy of the job, in the row and in the copy the
// tests fire.
func (f trigCronFixture) setOverlapPolicy(t *testing.T, ctx context.Context, policy domain.CronOverlapPolicy) {
	t.Helper()
	_, err := f.pool.Exec(ctx, `UPDATE jobs SET cron_overlap_policy = $2 WHERE id = $1`, f.job.ID, policy)
	require.NoError(t, err)
	f.job.CronOverlapPolicy = policy
}

func (f trigCronFixture) activeRuns(t *testing.T, ctx context.Context) int {
	t.Helper()
	n, err := f.st.CountActiveRunsForJob(ctx, f.job.ID)
	require.NoError(t, err)
	return n
}

// currentMinute is the latest time of an every-minute schedule. Near the end of
// a minute it waits for the next one, so the time stays the latest for the test.
func (f trigCronFixture) currentMinute(t *testing.T) time.Time {
	t.Helper()
	if now := time.Now(); now.Second() >= 45 {
		time.Sleep(time.Until(now.Truncate(time.Minute).Add(time.Minute + time.Second)))
	}
	return time.Now().UTC().Truncate(time.Minute)
}

// makeDue puts a schedule back to since, as if no leader had looked at it from
// then on. A schedule without a row stays without one.
func (f trigCronFixture) makeDue(t *testing.T, ctx context.Context, targetID string, since time.Time) {
	t.Helper()
	_, err := f.pool.Exec(ctx,
		`UPDATE schedules SET next_fire_at = $2, pending_since = NULL, attempts = 0 WHERE target_id = $1`, targetID, since)
	require.NoError(t, err)
}

// lead makes the job schedule due and runs one leader pass. It returns the
// scheduled time the pass stood for. The definition is aged first, so that time
// is not older than the last change.
func (f trigCronFixture) lead(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	at := f.currentMinute(t)
	_, err := f.pool.Exec(ctx, `UPDATE jobs SET updated_at = now() - interval '1 hour' WHERE id = $1`, f.job.ID)
	require.NoError(t, err)
	f.makeDue(t, ctx, f.job.ID, at)
	fireDue(t, f.scheduler(ctx, f.pq, time.Now()))
	return at
}

func (f trigCronFixture) armed(t *testing.T, ctx context.Context) bool {
	t.Helper()
	return f.count(t, ctx, `SELECT count(*) FROM schedules WHERE target_id = $1`, f.job.ID) == 1
}

func (f trigCronFixture) fireKeyClaimed(t *testing.T, ctx context.Context, at time.Time) bool {
	t.Helper()
	acquired, err := f.st.TryAcquireCronFire(ctx, f.job.ProjectID, cronFireKey(f.job.ID, at), time.Minute)
	require.NoError(t, err)
	return !acquired
}

func TestTRIG009_PauseStopsFiresAgainstTheRealStore(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)

	t.Run("TRIG-009 the schedule of a paused job does not fire, claims no fire key and shows why", func(t *testing.T) {
		require.NoError(t, f.st.PauseJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID, "maintenance"))
		at := f.lead(t, ctx)
		assert.Zero(t, f.activeRuns(t, ctx))
		schedule, err := f.st.GetSchedule(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.ScheduleRefusedJobPaused, schedule.LastRefusedReason)
		require.NotNil(t, schedule.LastRefusedAt)
		assert.True(t, schedule.LastRefusedAt.Equal(at), "refused %s, want %s", schedule.LastRefusedAt, at)
		assert.False(t, f.fireKeyClaimed(t, ctx, at.Add(time.Minute)),
			"a paused schedule must leave its fire keys unclaimed")
		assert.Zero(t, f.claims(t, ctx, at))
	})

	t.Run("TRIG-009 pausing again keeps the first pause time", func(t *testing.T) {
		first, err := f.st.GetJob(ctx, f.job.ID)
		require.NoError(t, err)
		require.True(t, first.Paused)
		require.NoError(t, f.st.PauseJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID, "maintenance"))
		second, err := f.st.GetJob(ctx, f.job.ID)
		require.NoError(t, err)
		assert.True(t, second.Paused)
		assert.Equal(t, first.PausedAt, second.PausedAt)
	})

	t.Run("TRIG-010 resuming arms the next fire and replays none of the missed ones", func(t *testing.T) {
		f.currentMinute(t)
		require.NoError(t, f.st.ResumeJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID))
		require.True(t, f.armed(t, ctx))
		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))
		assert.Zero(t, f.activeRuns(t, ctx), "arming a resumed schedule starts no catch-up run")
		assert.Equal(t, 1, f.count(t, ctx,
			`SELECT count(*) FROM schedules WHERE target_id = $1 AND next_fire_at > now()`, f.job.ID))

		f.lead(t, ctx)
		assert.Equal(t, 1, f.activeRuns(t, ctx))
	})
}

func TestTRIG011_TRIG012_RunsInFlightSurviveScheduleChanges(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)

	existing := &domain.JobRun{
		ID:        uuid.Must(uuid.NewV7()).String(),
		JobID:     f.job.ID,
		ProjectID: f.job.ProjectID,
		Status:    domain.RunStateQueued,
	}
	require.NoError(t, f.pq.Enqueue(ctx, existing))
	require.Equal(t, 1, f.activeRuns(t, ctx))
	untouched := func(t *testing.T) {
		t.Helper()
		got, err := f.st.GetRun(ctx, existing.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
	}

	t.Run("TRIG-011 pausing leaves the in-flight run and starts no new run", func(t *testing.T) {
		require.NoError(t, f.st.PauseJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID, "pause with a run in flight"))
		f.lead(t, ctx)
		assert.Equal(t, 1, f.activeRuns(t, ctx))
		untouched(t)
	})

	t.Run("TRIG-011 resuming starts new fires and leaves the in-flight run", func(t *testing.T) {
		require.NoError(t, f.st.ResumeJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID))
		f.lead(t, ctx)
		assert.Equal(t, 2, f.activeRuns(t, ctx))
		untouched(t)
	})

	t.Run("TRIG-012 deleting the job is refused while runs are in flight", func(t *testing.T) {
		err := f.st.DeleteJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID)
		require.Error(t, err)
		require.ErrorIs(t, err, store.ErrJobHasActiveRuns)
		assert.Equal(t, 2, f.activeRuns(t, ctx), "the in-flight runs are untouched")
	})

	t.Run("TRIG-012 clearing the schedule stops later fires and leaves the in-flight runs", func(t *testing.T) {
		current, err := f.st.GetJob(ctx, f.job.ID)
		require.NoError(t, err)
		current.Cron = ""
		require.NoError(t, f.st.UpdateJob(ctx, testutil.AccessProjectScope(current.ProjectID), current))

		assert.False(t, f.armed(t, ctx))
		f.lead(t, ctx)
		assert.Equal(t, 2, f.activeRuns(t, ctx))

		jobs, err := f.st.ListCronJobs(ctx, store.NewSystemScope("test"))
		require.NoError(t, err)
		for _, j := range jobs {
			assert.NotEqual(t, f.job.ID, j.ID)
		}
	})
}

func TestTRIG012_DeletedJobDoesNotFireAgainstTheRealStore(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)

	require.NoError(t, f.st.DeleteJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID))
	assert.False(t, f.armed(t, ctx))
	at := f.lead(t, ctx)

	runs, err := f.st.CountRunsForJobSince(ctx, f.job.ID, time.Hour)
	require.NoError(t, err)
	assert.Zero(t, runs)
	assert.False(t, f.fireKeyClaimed(t, ctx, at), "a deleted schedule claims no fire key")
}
