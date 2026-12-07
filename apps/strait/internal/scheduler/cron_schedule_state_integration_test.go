//go:build integration

package scheduler

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type trigCronFixture struct {
	pool *pgxpool.Pool
	st   *store.Queries
	pq   queue.Queue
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

func (f trigCronFixture) activeRuns(t *testing.T, ctx context.Context) int {
	t.Helper()
	n, err := f.st.CountActiveRunsForJob(ctx, f.job.ID)
	require.NoError(t, err)
	return n
}

func (f trigCronFixture) fire(ctx context.Context, at time.Time) {
	cs := NewCronScheduler(ctx, f.st, f.pq, nil)
	cs.now = trigFixedClock(at)
	// The entry carries the snapshot taken at the last reload, not the live row.
	cs.triggerJob(ctx, *f.job)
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
	at := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	t.Run("TRIG-009 a stale entry does not fire after the pause and claims no fire key", func(t *testing.T) {
		require.NoError(t, f.st.PauseJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID, "maintenance"))
		for i := range 3 {
			f.fire(ctx, at.Add(time.Duration(i)*time.Minute))
		}
		assert.Zero(t, f.activeRuns(t, ctx))
		for i := range 3 {
			assert.False(t, f.fireKeyClaimed(t, ctx, at.Add(time.Duration(i)*time.Minute)),
				"a paused schedule must leave its fire keys unclaimed")
		}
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

	t.Run("TRIG-010 resuming schedules the next fire and replays none of the missed ones", func(t *testing.T) {
		require.NoError(t, f.st.ResumeJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID))
		cs := NewCronScheduler(ctx, f.st, f.pq, nil)
		require.NoError(t, cs.LoadJobs(ctx))
		require.Len(t, cs.cron.Entries(), 1)
		assert.Zero(t, f.activeRuns(t, ctx), "loading a resumed schedule starts no catch-up run")

		f.fire(ctx, at.Add(10*time.Minute))
		assert.Equal(t, 1, f.activeRuns(t, ctx))
	})
}

func TestTRIG011_TRIG012_RunsInFlightSurviveScheduleChanges(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	at := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	existing := &domain.JobRun{
		ID:        uuid.Must(uuid.NewV7()).String(),
		JobID:     f.job.ID,
		ProjectID: f.job.ProjectID,
		Status:    domain.RunStateQueued,
	}
	require.NoError(t, f.pq.Enqueue(ctx, existing))
	require.Equal(t, 1, f.activeRuns(t, ctx))

	t.Run("TRIG-011 pausing leaves the in-flight run and starts no new run", func(t *testing.T) {
		require.NoError(t, f.st.PauseJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID, "pause with a run in flight"))
		f.fire(ctx, at)
		assert.Equal(t, 1, f.activeRuns(t, ctx))
		got, err := f.st.GetRun(ctx, existing.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
	})

	t.Run("TRIG-011 resuming starts new fires and leaves the in-flight run", func(t *testing.T) {
		require.NoError(t, f.st.ResumeJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID))
		f.fire(ctx, at.Add(time.Minute))
		assert.Equal(t, 2, f.activeRuns(t, ctx))
		got, err := f.st.GetRun(ctx, existing.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
	})

	t.Run("TRIG-012 deleting the job is refused while runs are in flight", func(t *testing.T) {
		err := f.st.DeleteJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID)
		require.Error(t, err)
		assert.True(t, errors.Is(err, store.ErrJobHasActiveRuns))
		assert.Equal(t, 2, f.activeRuns(t, ctx), "the in-flight runs are untouched")
	})

	t.Run("TRIG-012 clearing the schedule stops later fires and leaves the in-flight runs", func(t *testing.T) {
		current, err := f.st.GetJob(ctx, f.job.ID)
		require.NoError(t, err)
		current.Cron = ""
		require.NoError(t, f.st.UpdateJob(ctx, testutil.AccessProjectScope(current.ProjectID), current))

		f.fire(ctx, at.Add(2*time.Minute))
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
	at := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	require.NoError(t, f.st.DeleteJob(ctx, testutil.AccessProjectScope(f.job.ProjectID), f.job.ID))
	f.fire(ctx, at)

	runs, err := f.st.CountRunsForJobSince(ctx, f.job.ID, time.Now().Add(-time.Hour))
	require.NoError(t, err)
	assert.Zero(t, runs)
	assert.False(t, f.fireKeyClaimed(t, ctx, at), "a deleted schedule claims no fire key")
}
