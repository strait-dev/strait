//go:build integration

package scheduler

import (
	"context"
	"strconv"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/testutil"
)

// addJob creates another every-minute job in the fixture's project.
func (f trigCronFixture) addJob(t *testing.T, ctx context.Context, change func(*domain.Job)) *domain.Job {
	t.Helper()
	job := *f.job
	job.ID = uuid.Must(uuid.NewV7()).String()
	job.Slug = "cron-batch-" + job.ID
	if change != nil {
		change(&job)
	}
	require.NoError(t, f.st.CreateJob(ctx, &job))
	return &job
}

// makeAllDue makes every schedule due at the current minute.
func (f trigCronFixture) makeAllDue(t *testing.T, ctx context.Context) time.Time {
	t.Helper()
	at := f.currentMinute(t)
	_, err := f.pool.Exec(ctx, `UPDATE jobs SET updated_at = now() - interval '1 hour'`)
	require.NoError(t, err)
	_, err = f.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = $1, pending_since = NULL, attempts = 0`, at)
	require.NoError(t, err)
	return at
}

func (f trigCronFixture) runsOf(t *testing.T, ctx context.Context, job *domain.Job) int {
	t.Helper()
	return f.count(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1`, job.ID)
}

func (f trigCronFixture) enqueue(t *testing.T, ctx context.Context, job *domain.Job) string {
	t.Helper()
	run := &domain.JobRun{
		ID: uuid.Must(uuid.NewV7()).String(), JobID: job.ID, ProjectID: job.ProjectID, Status: domain.RunStateQueued,
	}
	require.NoError(t, f.pq.Enqueue(ctx, run))
	return run.ID
}

func (f trigCronFixture) stillDue(t *testing.T, ctx context.Context) int {
	t.Helper()
	return f.count(t, ctx, `SELECT count(*) FROM schedules WHERE next_fire_at <= now()`)
}

func TestTRIG043_BatchHoldsEveryFireToTheLimits(t *testing.T) {
	ctx := context.Background()

	t.Run("TRIG-043 TRIG-044 a batch stops at the queued run quota", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		for range 4 {
			f.addJob(t, ctx, nil)
		}
		_, err := f.pool.Exec(ctx, `
			INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, 2)
			ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = 2`, f.job.ProjectID)
		require.NoError(t, err)
		f.makeAllDue(t, ctx)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		assert.Equal(t, 2, f.count(t, ctx, `SELECT count(*) FROM runs`))
		assert.Equal(t, 5, f.count(t, ctx,
			`SELECT count(*) FROM idempotency_keys WHERE project_id = $1 AND key LIKE 'schedule:%'`, f.job.ProjectID),
			"a skipped fire is decided")
		assert.Zero(t, f.stillDue(t, ctx))
	})

	t.Run("TRIG-043 a job at its rate limit is skipped and the others fire", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		limited := f.addJob(t, ctx, func(j *domain.Job) { j.RateLimitMax, j.RateLimitWindowSecs = 1, 60 })
		free := f.addJob(t, ctx, func(j *domain.Job) { j.RateLimitMax, j.RateLimitWindowSecs = 5, 60 })
		f.enqueue(t, ctx, limited)
		f.makeAllDue(t, ctx)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		assert.Equal(t, 1, f.runsOf(t, ctx, limited))
		assert.Equal(t, 1, f.runsOf(t, ctx, free))
		assert.Equal(t, 1, f.runsOf(t, ctx, f.job))
	})

	t.Run("TRIG-038 TRIG-039 each overlap policy applies inside one batch", func(t *testing.T) {
		f := newTrigCronFixture(t, ctx)
		withPolicy := func(policy domain.CronOverlapPolicy) *domain.Job {
			return f.addJob(t, ctx, func(j *domain.Job) { j.CronOverlapPolicy = policy })
		}
		skip, idleSkip := withPolicy(domain.OverlapPolicySkip), withPolicy(domain.OverlapPolicySkip)
		replace, idleReplace := withPolicy(domain.OverlapPolicyCancelRunning), withPolicy(domain.OverlapPolicyCancelRunning)
		f.enqueue(t, ctx, skip)
		replaced := f.enqueue(t, ctx, replace)
		f.makeAllDue(t, ctx)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		assert.Equal(t, 1, f.runsOf(t, ctx, skip), "the active run is the only one")
		assert.Equal(t, 1, f.runsOf(t, ctx, idleSkip))
		assert.Equal(t, 2, f.runsOf(t, ctx, replace))
		assert.Equal(t, 1, f.runsOf(t, ctx, idleReplace))
		old, err := f.st.GetRun(ctx, replaced)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateCanceled, old.Status)
		active, err := f.st.CountActiveRunsForJob(ctx, replace.ID)
		require.NoError(t, err)
		assert.Equal(t, 1, active)
	})
}

func TestTRIG045_OneFailingFireDoesNotHoldBackItsBatch(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	jobs := make([]*domain.Job, 0, 6)
	for range 6 {
		jobs = append(jobs, f.addJob(t, ctx, nil))
	}
	broken := jobs[3]
	_, err := f.pool.Exec(ctx, `
		CREATE FUNCTION refuse_run() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE 'refused'; END $$;
		CREATE TRIGGER refuse_run BEFORE INSERT ON runs FOR EACH ROW
		WHEN (NEW.definition_id = '`+broken.ID+`'::uuid) EXECUTE FUNCTION refuse_run()`)
	require.NoError(t, err)
	dropped := false
	drop := func() {
		if !dropped {
			_, err := f.pool.Exec(ctx, `DROP TRIGGER refuse_run ON runs; DROP FUNCTION refuse_run()`)
			require.NoError(t, err)
			dropped = true
		}
	}
	t.Cleanup(drop)
	at := f.makeAllDue(t, ctx)

	t.Run("TRIG-045 the other fires commit and the failing one stays undecided", func(t *testing.T) {
		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		assert.Equal(t, 6, f.count(t, ctx, `SELECT count(*) FROM runs`))
		assert.Zero(t, f.runsOf(t, ctx, broken))
		assert.Equal(t, 1, f.count(t, ctx, `
			SELECT count(*) FROM schedules WHERE target_id = $1 AND attempts = 1 AND pending_since = $2`, broken.ID, at))
		assert.Zero(t, f.count(t, ctx, `SELECT count(*) FROM idempotency_keys WHERE key = $1`, cronFireKey(broken.ID, at)))
	})

	t.Run("TRIG-045 the retry fires the same time once", func(t *testing.T) {
		drop()
		_, err := f.pool.Exec(ctx, `UPDATE schedules SET next_fire_at = now() WHERE target_id = $1`, broken.ID)
		require.NoError(t, err)

		fireDue(t, f.scheduler(ctx, f.pq, time.Now()))

		assert.Equal(t, 1, f.count(t, ctx,
			`SELECT count(*) FROM runs WHERE definition_id = $1 AND idempotency_key = $2`, broken.ID, cronFireKey(broken.ID, at)))
		assert.Equal(t, 7, f.count(t, ctx, `SELECT count(*) FROM runs`))
	})
}

// A batch costs the same round trips whatever its size.
func TestTRIG047_BatchRoundTripsDoNotGrowWithItsSize(t *testing.T) {
	ctx := context.Background()
	measure := func(t *testing.T, size int) int64 {
		t.Helper()
		f := newTrigCronFixture(t, ctx)
		for i := range size - 1 {
			f.addJob(t, ctx, func(j *domain.Job) { j.Name = "batch " + strconv.Itoa(i) })
		}
		f.makeAllDue(t, ctx)

		tracer := &testutil.RoundTrips{}
		cfg := f.pool.Config()
		cfg.ConnConfig.Tracer = tracer
		pool, err := pgxpool.NewWithConfig(ctx, cfg)
		require.NoError(t, err)
		t.Cleanup(pool.Close)
		pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{})
		cs := NewCronScheduler(store.NewWithContextRouting(pool), pq, nil)

		tracer.Reset()
		fireDue(t, cs)

		require.Equal(t, size, f.count(t, ctx, `SELECT count(*) FROM runs`))
		return tracer.Count()
	}

	t.Run("TRIG-047 five fires and fifty take the same round trips", func(t *testing.T) {
		small := measure(t, 5)
		large := measure(t, 50)
		t.Logf("round trips: %d for 5 fires, %d for 50", small, large)
		assert.Equal(t, small, large)
	})
}

// A queue route is set up on a connection of its own, which a fire must not wait
// for while its transaction holds one: with a full pool nothing would free it.
func TestTRIG045_FireOnANewRouteNeedsOneConnection(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name       string
		workerJobs int
	}{
		{name: "TRIG-045 a single fire"},
		{name: "TRIG-045 a batch with a worker queue", workerJobs: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTrigCronFixture(t, ctx)
			for range tc.workerJobs {
				f.addJob(t, ctx, func(j *domain.Job) {
					j.ExecutionMode = domain.ExecutionModeWorker
					j.Queue = "reports"
				})
			}
			f.makeAllDue(t, ctx)
			cfg := f.pool.Config()
			cfg.MaxConns = 1
			pool, err := pgxpool.NewWithConfig(ctx, cfg)
			require.NoError(t, err)
			t.Cleanup(pool.Close)
			pq := queue.NewPgQueQueue(pool, queue.NewPostgresRunWriter(pool), queue.PgQueConfig{})
			cs := NewCronScheduler(store.NewWithContextRouting(pool), pq, nil)

			fireCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			_, err = cs.FireDue(fireCtx)

			require.NoError(t, err)
			assert.Equal(t, 1+tc.workerJobs, f.count(t, ctx, `SELECT count(*) FROM runs`))
			assert.Zero(t, f.stillDue(t, ctx))
		})
	}
}

func TestTRIG034_OnlyTheLeaderFires(t *testing.T) {
	ctx := context.Background()
	f := newTrigCronFixture(t, ctx)
	f.makeAllDue(t, ctx)

	holder, err := f.pool.Acquire(ctx)
	require.NoError(t, err)
	defer holder.Release()
	_, err = holder.Exec(ctx, `SELECT pg_advisory_lock($1)`, cronLeaderLockID)
	require.NoError(t, err)

	st := store.NewWithContextRouting(f.pool)
	cs := NewCronScheduler(st, f.pq, nil).WithAdvisoryLocker(st)
	runCtx, cancel := context.WithCancel(ctx)
	var follower conc.WaitGroup
	follower.Go(func() { cs.Run(runCtx) })
	defer func() {
		cancel()
		follower.Wait()
	}()

	t.Run("TRIG-034 a process without the lock leaves due schedules alone", func(t *testing.T) {
		require.Never(t, func() bool { return f.runsOf(t, ctx, f.job) > 0 }, 2*cronIdleInterval, 100*time.Millisecond)
		assert.Equal(t, 1, f.stillDue(t, ctx))
	})

	t.Run("TRIG-034 it takes over once the lock is free", func(t *testing.T) {
		_, err := holder.Exec(ctx, `SELECT pg_advisory_unlock($1)`, cronLeaderLockID)
		require.NoError(t, err)

		require.Eventually(t, func() bool { return f.runsOf(t, ctx, f.job) == 1 }, 10*time.Second, 50*time.Millisecond)
	})
}
