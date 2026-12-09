//go:build integration

package scheduler

import (
	"context"
	"encoding/json"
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

// trigPausesBeforeCommit writes the run in the fire transaction and runs pause
// while that transaction is still open.
type trigPausesBeforeCommit struct {
	queue.Queue
	pause func()
}

func (q trigPausesBeforeCommit) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	if err := q.Queue.EnqueueInTx(ctx, tx, run); err != nil {
		return err
	}
	q.pause()
	return nil
}

// waitingForAdvisoryLock reports whether a session of this database is blocked
// on an advisory lock.
func (f trigCronFixture) waitingForAdvisoryLock(t *testing.T, ctx context.Context) bool {
	t.Helper()
	return f.count(t, ctx, `
		SELECT count(*) FROM pg_locks
		WHERE locktype = 'advisory' AND NOT granted
		  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`) > 0
}

// trigStoreWorkflowTrigger writes the run a workflow engine would. before runs
// between the fire's checks and that write.
type trigStoreWorkflowTrigger struct {
	st     *store.Queries
	before func()
}

func (tr trigStoreWorkflowTrigger) TriggerWorkflow(ctx context.Context, workflowID, projectID string, _ json.RawMessage, triggeredBy string, _ []domain.StepOverride, tags map[string]string) (*domain.WorkflowRun, error) {
	if tr.before != nil {
		tr.before()
	}
	run := &domain.WorkflowRun{
		ID: uuid.Must(uuid.NewV7()).String(), WorkflowID: workflowID, ProjectID: projectID,
		TriggeredBy: triggeredBy, Tags: tags,
	}
	if err := tr.st.CreateWorkflowRun(ctx, run); err != nil {
		return nil, err
	}
	return run, nil
}

func (f trigCronFixture) cronWorkflow(t *testing.T, ctx context.Context) *domain.Workflow {
	t.Helper()
	wf := &domain.Workflow{
		ID: uuid.Must(uuid.NewV7()).String(), ProjectID: f.job.ProjectID, Name: "cron-wf",
		Slug: "cron-wf-" + uuid.Must(uuid.NewV7()).String(), Enabled: true, Version: 1,
		Cron: "* * * * *",
	}
	require.NoError(t, f.st.CreateWorkflow(ctx, wf))
	return wf
}

func (f trigCronFixture) workflowRuns(t *testing.T, ctx context.Context, workflowID string) int {
	t.Helper()
	return f.count(t, ctx, `SELECT count(*) FROM workflow_runs WHERE workflow_id = $1`, workflowID)
}

func TestTRIG025_SlowWorkflowFireCreatesOneRun(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	wf := f.cronWorkflow(t, ctx)
	at := time.Now().UTC().Truncate(time.Minute)
	key := cronFireKey(wf.ID, at)
	fire := func(trigger trigStoreWorkflowTrigger) {
		cs := NewCronScheduler(f.st, f.pq, trigger)
		cs.now = fixedClock(at)
		cs.triggerWorkflow(ctx, *wf)
	}

	t.Run("S2 TRIG-025 a fire that outlived its claim does not create a second run", func(t *testing.T) {
		fire(trigStoreWorkflowTrigger{st: f.st, before: func() {
			_, err := f.pool.Exec(ctx, `UPDATE idempotency_keys SET expires_at = NOW() - INTERVAL '1 second' WHERE project_id = $1 AND key = $2`,
				wf.ProjectID, key)
			require.NoError(t, err)
			fire(trigStoreWorkflowTrigger{st: f.st})
		}})

		assert.Equal(t, 1, f.workflowRuns(t, ctx, wf.ID))
	})

	t.Run("S2 only a cron run of the same fire time is refused", func(t *testing.T) {
		create := func(triggeredBy, fireKey string) error {
			return f.st.CreateWorkflowRun(ctx, &domain.WorkflowRun{
				WorkflowID: wf.ID, ProjectID: wf.ProjectID, TriggeredBy: triggeredBy,
				Tags: map[string]string{cronTagFireKey: fireKey},
			})
		}
		require.ErrorIs(t, create(domain.TriggerCron, key), domain.ErrCronFireAlreadyRun)
		require.NoError(t, create(domain.TriggerManual, key))
		require.NoError(t, create(domain.TriggerCron, cronFireKey(wf.ID, at.Add(time.Minute))))
	})
}

func TestTRIG042_WorkflowRunLimitHoldsAcrossCreations(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	wf := f.cronWorkflow(t, ctx)
	create := func(q *store.Queries) error {
		return q.CreateWorkflowRunBootstrap(ctx, &domain.WorkflowRun{
			ID: uuid.Must(uuid.NewV7()).String(), WorkflowID: wf.ID, ProjectID: wf.ProjectID,
			Status: domain.WfStatusPending, TriggeredBy: domain.TriggerManual,
		}, nil, time.Now(), 1)
	}

	t.Run("S3 TRIG-042 two creations cannot both take the last place", func(t *testing.T) {
		var wg conc.WaitGroup
		defer wg.Wait()
		second := make(chan error, 1)

		require.NoError(t, f.st.WithTxQueries(ctx, func(first *store.Queries) error {
			if err := create(first); err != nil {
				return err
			}
			wg.Go(func() { second <- create(f.st) })
			// The second creation waits for the first to commit, then counts.
			require.Eventually(t, func() bool { return f.waitingForAdvisoryLock(t, ctx) }, 10*time.Second, 10*time.Millisecond)
			return nil
		}))

		require.ErrorIs(t, <-second, domain.ErrWorkflowRunLimit)
		assert.Equal(t, 1, f.workflowRuns(t, ctx, wf.ID))
	})
}

func TestTRIG038_SkipHoldsAcrossFires(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	f.setOverlapPolicy(t, ctx, domain.OverlapPolicySkip)
	at := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	next := at.Add(time.Minute)

	t.Run("S4 TRIG-038 a fire waits for another fire's run before it counts", func(t *testing.T) {
		var wg conc.WaitGroup
		defer wg.Wait()

		f.scheduler(ctx, trigPausesBeforeCommit{Queue: f.pq, pause: func() {
			wg.Go(func() { f.scheduler(ctx, f.pq, next).triggerJob(ctx, *f.job) })
			require.Eventually(t, func() bool { return f.waitingForAdvisoryLock(t, ctx) }, 10*time.Second, 10*time.Millisecond)
		}}, at).triggerJob(ctx, *f.job)
		wg.Wait()

		assert.Equal(t, 1, f.runsFor(t, ctx, at))
		assert.Zero(t, f.runsFor(t, ctx, next))
		assert.Equal(t, 1, f.claims(t, ctx, next))
	})
}

// scheduler builds a scheduler over the store the server uses, whose reads join
// the fire transaction instead of taking another pool connection.
func (f trigCronFixture) scheduler(ctx context.Context, q queue.Queue, at time.Time) *CronScheduler {
	cs := NewCronScheduler(store.NewWithContextRouting(f.pool), q, nil)
	cs.now = fixedClock(at)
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
	return f.count(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1 AND idempotency_key = $2`,
		f.job.ID, cronFireKey(f.job.ID, at))
}

func TestTRIG048_FireClaimAndRunCommitTogether(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	_, err := f.pool.Exec(ctx, `UPDATE jobs SET updated_at = NOW() - INTERVAL '1 hour' WHERE id = $1`, f.job.ID)
	require.NoError(t, err)
	at := f.currentMinute(t)

	t.Run("TRIG-048 a fire that dies before commit leaves neither claim nor run", func(t *testing.T) {
		f.scheduler(ctx, trigDiesBeforeCommit{Queue: f.pq}, at).triggerJob(ctx, *f.job)

		assert.Zero(t, f.claims(t, ctx, at))
		assert.Zero(t, f.runsFor(t, ctx, at))
	})

	t.Run("TRIG-048 the next leader repeats the fire once under the same key", func(t *testing.T) {
		f.makeDue(t, ctx, f.job.ID, at)
		var wg conc.WaitGroup
		// One fewer than the test pool holds, so a leader waiting on a row never
		// starves the one it waits for.
		for range 3 {
			wg.Go(func() {
				_, err := f.scheduler(ctx, f.pq, time.Now()).FireDue(ctx)
				assert.NoError(t, err)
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
	f.setOverlapPolicy(t, ctx, domain.OverlapPolicyCancelRunning)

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

// trigDiesAfterCommit loses every write the fire makes after its commit, which
// is what a worker killed there leaves behind.
type trigDiesAfterCommit struct{ *store.Queries }

func (trigDiesAfterCommit) CancelChildRunsByParentIDs(context.Context, []string, time.Time, string) (int64, error) {
	return 0, nil
}

func TestCronCancelRunningCancelsDescendantsWithTheFire(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	f.setOverlapPolicy(t, ctx, domain.OverlapPolicyCancelRunning)

	// Children belong to another job, so only the parent link reaches them.
	childJob := *f.job
	childJob.ID, childJob.Slug, childJob.Cron = uuid.Must(uuid.NewV7()).String(), "cron-child", ""
	require.NoError(t, f.st.CreateJob(ctx, &childJob))
	enqueue := func(jobID, parentID string) string {
		run := &domain.JobRun{
			ID: uuid.Must(uuid.NewV7()).String(), JobID: jobID, ProjectID: f.job.ProjectID,
			ParentRunID: parentID, Status: domain.RunStateQueued,
		}
		require.NoError(t, f.pq.Enqueue(ctx, run))
		return run.ID
	}
	parent := enqueue(f.job.ID, "")
	child := enqueue(childJob.ID, parent)
	grandchild := enqueue(childJob.ID, child)

	runs := map[string]string{"parent": parent, "child": child, "grandchild": grandchild}
	states := func(t *testing.T) map[string]domain.RunStateName {
		t.Helper()
		got := make(map[string]domain.RunStateName, len(runs))
		for name, id := range runs {
			run, err := f.st.GetRun(ctx, id)
			require.NoError(t, err)
			got[name] = run.Status
		}
		return got
	}
	at := time.Date(2026, time.June, 1, 9, 0, 0, 0, time.UTC)
	fire := func(at time.Time) {
		cs := NewCronScheduler(trigDiesAfterCommit{f.st}, f.pq, nil)
		cs.now = fixedClock(at)
		cs.triggerJob(ctx, *f.job)
	}

	t.Run("a failed descendant cancel cancels nothing and keeps the new run", func(t *testing.T) {
		_, err := f.pool.Exec(ctx, `
			CREATE FUNCTION refuse_cancel() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'refused'; END $$;
			CREATE TRIGGER refuse_cancel BEFORE UPDATE ON runs FOR EACH ROW
			WHEN (NEW.id = '`+grandchild+`'::uuid) EXECUTE FUNCTION refuse_cancel()`)
		require.NoError(t, err)
		t.Cleanup(func() {
			_, err := f.pool.Exec(ctx, `DROP TRIGGER refuse_cancel ON runs; DROP FUNCTION refuse_cancel()`)
			require.NoError(t, err)
		})

		fire(at)

		assert.Equal(t, map[string]domain.RunStateName{
			"parent": domain.RunStateQueued, "child": domain.RunStateQueued, "grandchild": domain.RunStateQueued,
		}, states(t))
		assert.Equal(t, 1, f.runsFor(t, ctx, at))
	})

	t.Run("descendants are canceled in the fire transaction", func(t *testing.T) {
		fire(at.Add(time.Minute))

		assert.Equal(t, map[string]domain.RunStateName{
			"parent": domain.RunStateCanceled, "child": domain.RunStateCanceled, "grandchild": domain.RunStateCanceled,
		}, states(t))
	})
}

// The schedule row is locked while a pass plans a fire and moves in the same
// transaction as the run, so a leader whose clock runs behind finds nothing due
// and cannot fire an older time over the run of a newer one.
func TestTRIG032_LaggingLeaderCannotCancelTheRunOfANewerFire(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	f.setOverlapPolicy(t, ctx, domain.OverlapPolicyCancelRunning)
	minute := f.currentMinute(t)
	f.makeAllDue(t, ctx)

	fireDue(t, f.scheduler(ctx, f.pq, minute.Add(time.Second)))
	require.Equal(t, 1, f.runsFor(t, ctx, minute))
	require.Equal(t, 1, f.activeRuns(t, ctx))

	taken, err := f.scheduler(ctx, f.pq, minute.Add(-2*time.Minute)).FireDue(ctx)

	require.NoError(t, err)
	assert.Zero(t, taken, "the schedule moved with the run, so it is not due")
	assert.Equal(t, 1, f.activeRuns(t, ctx))
	assert.Equal(t, 1, f.runsFor(t, ctx, minute))
}
