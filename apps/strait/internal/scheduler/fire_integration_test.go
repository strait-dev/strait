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

	"github.com/google/uuid"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// trigDiesBeforeCommit writes the run in the fire transaction and then fails,
// which is what a worker killed before the commit leaves behind.
type trigDiesBeforeCommit struct{ queue.Queue }

func (q trigDiesBeforeCommit) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	if err := q.Queue.EnqueueInTx(ctx, tx, run); err != nil {
		return err
	}
	return errors.New("worker died before commit")
}

// scheduler builds a scheduler over the store the server uses, whose reads join
// the fire transaction instead of taking another pool connection.
func (f trigCronFixture) scheduler(ctx context.Context, q queue.Queue, at time.Time) *CronScheduler {
	cs := NewCronScheduler(ctx, store.NewWithContextRouting(f.pool), q, nil)
	cs.now = trigFixedClock(at)
	return cs
}

func (f trigCronFixture) count(t *testing.T, ctx context.Context, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.pool.QueryRow(ctx, query, args...).Scan(&n))
	return n
}

func (f trigCronFixture) claims(t *testing.T, ctx context.Context, at time.Time) int {
	t.Helper()
	return f.count(t, ctx, `SELECT count(*) FROM idempotency_keys WHERE project_id = $1 AND key = $2`,
		f.job.ProjectID, cronFireKey(f.job.ID, at))
}

func (f trigCronFixture) runsFor(t *testing.T, ctx context.Context, at time.Time) int {
	t.Helper()
	return f.count(t, ctx, `SELECT count(*) FROM job_runs WHERE job_id = $1 AND idempotency_key = $2`,
		f.job.ID, cronFireKey(f.job.ID, at))
}

func TestTRIG048_FireClaimAndRunCommitTogether(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	_, err := f.pool.Exec(ctx, `UPDATE jobs SET updated_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, f.job.ID)
	require.NoError(t, err)
	at := time.Now().UTC().Truncate(time.Minute)

	t.Run("TRIG-048 a fire that dies before commit leaves neither claim nor run", func(t *testing.T) {
		f.scheduler(ctx, trigDiesBeforeCommit{Queue: f.pq}, at).triggerJob(ctx, *f.job)

		assert.Zero(t, f.claims(t, ctx, at))
		assert.Zero(t, f.runsFor(t, ctx, at))
	})

	t.Run("TRIG-048 the next load repeats the fire once under the same key", func(t *testing.T) {
		var wg conc.WaitGroup
		// One fewer than the test pool holds, so a waiting claim never starves
		// the fire it waits for.
		for range 3 {
			wg.Go(func() {
				assert.NoError(t, f.scheduler(ctx, f.pq, at.Add(59*time.Second)).LoadJobs(ctx))
			})
		}
		wg.Wait()

		assert.Equal(t, 1, f.claims(t, ctx, at))
		assert.Equal(t, 1, f.runsFor(t, ctx, at))
		assert.Equal(t, 1, f.activeRuns(t, ctx))
	})
}

func TestTRIG032_CancelRunningReplacesTheActiveRun(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	_, err := f.pool.Exec(ctx, `UPDATE jobs SET cron_overlap_policy = 'cancel_running' WHERE id = $1`, f.job.ID)
	require.NoError(t, err)

	existing := &domain.JobRun{
		ID:        uuid.Must(uuid.NewV7()).String(),
		JobID:     f.job.ID,
		ProjectID: f.job.ProjectID,
		Status:    domain.RunStateQueued,
	}
	require.NoError(t, f.pq.Enqueue(ctx, existing))
	at := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)

	t.Run("TRIG-032 a failed enqueue cancels nothing", func(t *testing.T) {
		f.scheduler(ctx, trigDiesBeforeCommit{Queue: f.pq}, at).triggerJob(ctx, *f.job)

		got, err := f.st.GetRun(ctx, existing.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateQueued, got.Status)
	})

	t.Run("TRIG-032 the fire cancels the active run and leaves its own", func(t *testing.T) {
		f.scheduler(ctx, f.pq, at).triggerJob(ctx, *f.job)

		got, err := f.st.GetRun(ctx, existing.ID)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, got.Status)
		assert.Equal(t, 1, f.runsFor(t, ctx, at))
		assert.Equal(t, 1, f.activeRuns(t, ctx))
	})
}

func TestTRIG026_CronFireClaimExpiry(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	key := cronFireKey(f.job.ID, time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC))
	claim := func(ttl time.Duration) bool {
		acquired, err := f.st.TryAcquireCronFire(ctx, f.job.ProjectID, key, ttl)
		require.NoError(t, err)
		return acquired
	}
	expire := func() {
		_, err := f.pool.Exec(ctx, `UPDATE idempotency_keys SET expires_at = NOW() - INTERVAL '1 second' WHERE project_id = $1 AND key = $2`,
			f.job.ProjectID, key)
		require.NoError(t, err)
	}

	t.Run("TRIG-026 a live claim is refused and an expired one is taken over", func(t *testing.T) {
		require.True(t, claim(time.Hour))
		assert.False(t, claim(time.Hour))
		expire()
		assert.True(t, claim(time.Hour))
	})

	t.Run("TRIG-026 keeping a claim sets its lifetime", func(t *testing.T) {
		require.NoError(t, f.st.KeepCronFire(ctx, f.job.ProjectID, key, 25*time.Hour))
		assert.Equal(t, 1, f.count(t, ctx, `
			SELECT count(*) FROM idempotency_keys
			WHERE project_id = $1 AND key = $2
			  AND expires_at BETWEEN NOW() + INTERVAL '24 hours' AND NOW() + INTERVAL '25 hours'`,
			f.job.ProjectID, key))
	})
}

func TestTRIG048_CronWorkflowRunLookup(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	wf := &domain.Workflow{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: f.job.ProjectID, Name: "cron-wf",
		Slug: "cron-wf-" + uuid.Must(uuid.NewV7()).String(), Enabled: true, Version: 1,
	}
	require.NoError(t, f.st.CreateWorkflow(ctx, wf))
	key := cronFireKey(wf.ID, time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC))
	exists := func(projectID string) bool {
		found, err := f.st.CronWorkflowRunExists(ctx, projectID, wf.ID, key)
		require.NoError(t, err)
		return found
	}

	t.Run("TRIG-048 a workflow run is found by its fire key within its project", func(t *testing.T) {
		assert.False(t, exists(f.job.ProjectID))
		require.NoError(t, f.st.CreateWorkflowRun(ctx, &domain.WorkflowRun{
			ID: uuid.Must(uuid.NewV7()).String(), WorkflowID: wf.ID, ProjectID: f.job.ProjectID,
			Status: domain.WfStatusPending, TriggeredBy: domain.TriggerCron,
			Tags: map[string]string{cronTagFireKey: key},
		}))
		assert.True(t, exists(f.job.ProjectID))
		assert.False(t, exists(uuid.Must(uuid.NewV7()).String()))
	})
}
