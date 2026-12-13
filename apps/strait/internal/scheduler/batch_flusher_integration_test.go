//go:build integration

package scheduler_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/usage"
)

// refusingQueue refuses every run of the projects it names, as usage does for a
// project over its limit, and counts the refusals.
type refusingQueue struct {
	queue.Queue

	overLimit map[string]bool
	refused   int
}

func (q *refusingQueue) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	if q.overLimit[run.ProjectID] {
		q.refused++
		return usage.ErrOverLimit
	}
	return q.Queue.EnqueueInTx(ctx, tx, run)
}

// seedDueBatches buffers one item under each of keys batch keys of the job. The
// items are past the job's window, and age older than now.
func seedDueBatches(t *testing.T, ctx context.Context, job *domain.Job, keys int, age time.Duration) {
	t.Helper()
	_, err := getTestDB(t).Pool.Exec(ctx, `
		INSERT INTO batch_buffer (job_id, project_id, environment_id, batch_key, payload, created_at)
		SELECT j.id, j.project_id, j.environment_id, 'key-' || n, '{}', now() - $2::interval
		FROM jobs j, generate_series(1, $3::int) AS n
		WHERE j.id = $1`, job.ID, age, keys)
	require.NoError(t, err)
}

func bufferedItems(t *testing.T, ctx context.Context, jobID string) int {
	t.Helper()
	return intCount(t, ctx, `SELECT count(*) FROM batch_buffer WHERE job_id = $1`, jobID)
}

func intCount(t *testing.T, ctx context.Context, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, getTestDB(t).Pool.QueryRow(ctx, query, args...).Scan(&n))
	return n
}

func batched(j *domain.Job) {
	j.BatchWindowSecs = 1
	j.BatchMaxSize = 10
}

// Batches that cannot flush stay due, so they must not fill the pages of a pass.
func TestIntegration_BatchFlusherHeldBatches(t *testing.T) {
	setup := func(t *testing.T) (context.Context, *store.Queries) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		t.Cleanup(cancel)
		intTestClean(t, ctx)
		return ctx, intTestStore(t)
	}

	t.Run("TRIG-106 the batches of a disabled job do not keep another project's out", func(t *testing.T) {
		ctx, st := setup(t)
		off := intCreateJob(t, ctx, st, testutil.ID("proj-batch-disabled"), batched)
		_, err := getTestDB(t).Pool.Exec(ctx, `UPDATE jobs SET enabled = false WHERE id = $1`, off.ID)
		require.NoError(t, err)
		on := intCreateJob(t, ctx, st, testutil.ID("proj-batch-enabled"), batched)
		seedDueBatches(t, ctx, off, 2000, time.Hour)
		seedDueBatches(t, ctx, on, 20, time.Minute)

		require.NoError(t, scheduler.NewBatchFlusher(st, intTestQueue(t), time.Second).Job().RunOnce(ctx))

		assert.Zero(t, bufferedItems(t, ctx, on.ID), "every batch of the enabled job is flushed")
		assert.Equal(t, 20, intCount(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1`, on.ID))
		assert.Equal(t, 2000, bufferedItems(t, ctx, off.ID), "the disabled job keeps its items")
	})

	t.Run("TRIG-107 the batches of a project over its limit do not keep another project's out", func(t *testing.T) {
		ctx, st := setup(t)
		over := intCreateJob(t, ctx, st, testutil.ID("proj-batch-over"), batched)
		within := intCreateJob(t, ctx, st, testutil.ID("proj-batch-within"), batched)
		seedDueBatches(t, ctx, over, 2000, time.Hour)
		seedDueBatches(t, ctx, within, 20, time.Minute)
		q := &refusingQueue{Queue: intTestQueue(t), overLimit: map[string]bool{over.ProjectID: true}}

		require.NoError(t, scheduler.NewBatchFlusher(st, q, time.Second).Job().RunOnce(ctx))

		assert.Zero(t, bufferedItems(t, ctx, within.ID), "every batch of the other project is flushed")
		assert.Equal(t, 2000, bufferedItems(t, ctx, over.ID), "the refused items stay buffered")
		assert.Equal(t, 1, q.refused, "a pass asks once for a project over its limit")
	})

	t.Run("TRIG-107 many projects over their limits do not keep another project's out", func(t *testing.T) {
		ctx, st := setup(t)
		q := &refusingQueue{Queue: intTestQueue(t), overLimit: map[string]bool{}}
		for range 110 {
			over := intCreateJob(t, ctx, st, testutil.ID("proj-batch-over-"+intNewID()), batched)
			seedDueBatches(t, ctx, over, 1, time.Hour)
			q.overLimit[over.ProjectID] = true
		}
		within := intCreateJob(t, ctx, st, testutil.ID("proj-batch-within"), batched)
		seedDueBatches(t, ctx, within, 20, time.Minute)

		require.NoError(t, scheduler.NewBatchFlusher(st, q, time.Second).Job().RunOnce(ctx))

		assert.Zero(t, bufferedItems(t, ctx, within.ID))
	})

	t.Run("TRIG-108 one pass flushes a backlog longer than a page, oldest first and fair between projects", func(t *testing.T) {
		ctx, st := setup(t)
		busy := intCreateJob(t, ctx, st, testutil.ID("proj-batch-busy"), batched)
		quiet := intCreateJob(t, ctx, st, testutil.ID("proj-batch-quiet"), batched)
		seedDueBatches(t, ctx, busy, 350, time.Hour)
		seedDueBatches(t, ctx, quiet, 2, time.Minute)

		batches, err := st.ListFlushableBatches(ctx, store.HeldBatches{})
		require.NoError(t, err)
		projects := make([]string, 0, 4)
		for _, batch := range batches[:4] {
			projects = append(projects, batch.ProjectID)
		}
		assert.Equal(t, []string{busy.ProjectID, quiet.ProjectID, busy.ProjectID, quiet.ProjectID}, projects)

		require.NoError(t, scheduler.NewBatchFlusher(st, intTestQueue(t), time.Second).Job().RunOnce(ctx))

		assert.Zero(t, bufferedItems(t, ctx, busy.ID))
		assert.Zero(t, bufferedItems(t, ctx, quiet.ID))
	})

	t.Run("TRIG-108 one pass flushes every full batch of one key", func(t *testing.T) {
		ctx, st := setup(t)
		job := intCreateJob(t, ctx, st, testutil.ID("proj-batch-one-key"), batched)
		_, err := getTestDB(t).Pool.Exec(ctx, `
			INSERT INTO batch_buffer (job_id, project_id, environment_id, batch_key, payload, created_at)
			SELECT j.id, j.project_id, j.environment_id, 'one', '{}', now() - interval '1 hour' + n * interval '1 second'
			FROM jobs j, generate_series(1, 25) AS n WHERE j.id = $1`, job.ID)
		require.NoError(t, err)

		require.NoError(t, scheduler.NewBatchFlusher(st, intTestQueue(t), time.Second).Job().RunOnce(ctx))

		rows, err := getTestDB(t).Pool.Query(ctx,
			`SELECT jsonb_array_length(payload->'items') FROM runs WHERE definition_id = $1 ORDER BY created_at`, job.ID)
		require.NoError(t, err)
		sizes, err := pgx.CollectRows(rows, pgx.RowTo[int])
		require.NoError(t, err)
		assert.Equal(t, []int{10, 10, 5}, sizes)
	})
}
