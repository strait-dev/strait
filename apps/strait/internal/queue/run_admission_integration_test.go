//go:build integration

package queue_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/testutil"
	"strait/internal/usage"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func usageQueue(t *testing.T, limits string, mode usage.Mode) *queue.PgQueQueue {
	t.Helper()
	parsed, err := usage.ParseLimits(limits)
	require.NoError(t, err)
	svc, err := usage.New(usage.Options{Store: usage.PGStore{}, DB: testDB.Pool, Limits: parsed, Mode: mode})
	require.NoError(t, err)
	return queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
		TickInterval:  10 * time.Millisecond,
		ConsumerName:  "usage-" + newID(),
		NackDelay:     10 * time.Millisecond,
		ReceiveWindow: 100,
		RunAdmission:  queue.UsageRunAdmission(svc),
	})
}

func usageRuns(t *testing.T, ctx context.Context, projectID string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, testDB.Pool.QueryRow(ctx,
		`SELECT COALESCE(SUM(amount), 0) FROM usage_daily WHERE project_id = $1 AND meter = 'runs'`, projectID).Scan(&n))
	return n
}

func jobRunCount(t *testing.T, ctx context.Context, projectID string) int64 {
	t.Helper()
	var n int64
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT COUNT(*) FROM job_runs WHERE project_id = $1`, projectID).Scan(&n))
	return n
}

func TestRunAdmission_Integration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	t.Run("RUNS-209 the run that reaches the daily limit is accepted and the next is refused without a row", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-admission-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		q := usageQueue(t, `{"projects":{"`+projectID+`":{"runs_per_day":2}}}`, usage.ModeEnforce)

		mustEnqueueRun(t, ctx, q, job)
		mustEnqueueRun(t, ctx, q, job)
		err := q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID})
		var over *usage.OverLimitError
		require.ErrorAs(t, err, &over)
		assert.EqualValues(t, 2, over.Limit)
		assert.EqualValues(t, 2, usageRuns(t, ctx, projectID))
		assert.EqualValues(t, 2, jobRunCount(t, ctx, projectID), "a refused run leaves no row")
	})

	t.Run("RUNS-212 a usage store outage refuses the enqueue and writes no run", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-outage-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		parsed, err := usage.ParseLimits(`{"default":{"runs_per_day":10}}`)
		require.NoError(t, err)
		down := usage.NewMemoryStore()
		down.FailWith(errors.New("usage store down"))
		svc, err := usage.New(usage.Options{Store: down, DB: testDB.Pool, Limits: parsed})
		require.NoError(t, err)
		q := queue.NewPgQueQueue(testDB.Pool, queue.NewPostgresRunWriter(testDB.Pool), queue.PgQueConfig{
			TickInterval: 10 * time.Millisecond, ConsumerName: "usage-" + newID(), RunAdmission: queue.UsageRunAdmission(svc),
		})

		err = q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID})

		require.ErrorIs(t, err, usage.ErrServiceDegraded)
		assert.EqualValues(t, 0, jobRunCount(t, ctx, projectID), "a run is never stored without being counted")
	})

	t.Run("RUNS-124 a run with a later attempt is the same run and counts nothing", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-attempt-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		q := usageQueue(t, `{"default":{"runs_per_day":1}}`, usage.ModeEnforce)
		mustEnqueueRun(t, ctx, q, job)
		require.NoError(t, q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, Attempt: 2}))
		assert.EqualValues(t, 1, usageRuns(t, ctx, projectID))
	})

	t.Run("USE-007 a rolled back enqueue transaction leaves no counted run", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-rollback-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		q := usageQueue(t, "", usage.ModeEnforce)

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, q.EnqueueInTx(ctx, tx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID}))
		require.NoError(t, tx.Rollback(ctx))
		assert.EqualValues(t, 0, usageRuns(t, ctx, projectID))
		assert.EqualValues(t, 0, jobRunCount(t, ctx, projectID))
	})

	t.Run("USE-006 a repeated idempotency key conflicts and is not counted twice", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-idem-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		q := usageQueue(t, "", usage.ModeEnforce)
		first := &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, IdempotencyKey: "key-1"}
		require.NoError(t, q.Enqueue(ctx, first))
		err := q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID, IdempotencyKey: "key-1"})
		require.ErrorIs(t, err, domain.ErrIdempotencyConflict)
		assert.EqualValues(t, 1, usageRuns(t, ctx, projectID))
	})

	t.Run("USE-036 a burst of enqueues never passes the limit", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-burst-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		q := usageQueue(t, `{"default":{"runs_per_month":10}}`, usage.ModeEnforce)

		var accepted, refused atomic.Int32
		var wg sync.WaitGroup
		for range 30 {
			wg.Add(1)
			go func() {
				defer wg.Done()
				err := q.Enqueue(ctx, &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID})
				switch {
				case err == nil:
					accepted.Add(1)
				case errors.Is(err, usage.ErrOverLimit):
					refused.Add(1)
				default:
					assert.NoError(t, err)
				}
			}()
		}
		wg.Wait()
		assert.EqualValues(t, 10, accepted.Load())
		assert.EqualValues(t, 20, refused.Load())
		assert.EqualValues(t, 10, jobRunCount(t, ctx, projectID))
	})

	t.Run("USE-009 a batch enqueue counts each run and is refused whole past the limit", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-batch-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		q := usageQueue(t, `{"default":{"runs_per_day":5}}`, usage.ModeEnforce)

		batch := func(n int) []*domain.JobRun {
			runs := make([]*domain.JobRun, n)
			for i := range runs {
				runs[i] = &domain.JobRun{ID: newID(), JobID: job.ID, ProjectID: projectID}
			}
			return runs
		}
		inserted, err := q.EnqueueBatch(ctx, batch(3))
		require.NoError(t, err)
		assert.EqualValues(t, 3, inserted)
		_, err = q.EnqueueBatch(ctx, batch(3))
		require.ErrorIs(t, err, usage.ErrOverLimit)
		assert.EqualValues(t, 3, usageRuns(t, ctx, projectID))
		assert.EqualValues(t, 3, jobRunCount(t, ctx, projectID))
	})

	t.Run("USE-039 warn mode lets runs past the limit through", func(t *testing.T) {
		mustClean(t, ctx)
		st := mustStore(t)
		projectID := testutil.ID("usage-warn-" + newID())
		job := mustCreateJob(t, ctx, st, projectID)
		q := usageQueue(t, `{"default":{"runs_per_day":1}}`, usage.ModeWarn)
		mustEnqueueRun(t, ctx, q, job)
		mustEnqueueRun(t, ctx, q, job)
		assert.EqualValues(t, 2, usageRuns(t, ctx, projectID))
	})
}
