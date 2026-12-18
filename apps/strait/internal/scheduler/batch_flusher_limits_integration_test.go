//go:build integration

package scheduler_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// batchFixture flushes batches against a real database.
type batchFixture struct {
	st *store.Queries
	q  queue.Queue
}

func newBatchFixture(t *testing.T) (context.Context, batchFixture) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	intTestClean(t, ctx)
	return ctx, batchFixture{st: intTestStore(t), q: intTestQueue(t)}
}

func (f batchFixture) flush(t *testing.T, ctx context.Context) {
	t.Helper()
	require.NoError(t, scheduler.NewBatchFlusher(f.st, f.q, time.Second).Job().RunOnce(ctx))
}

func batchRuns(t *testing.T, ctx context.Context, jobID string) int {
	t.Helper()
	return intCount(t, ctx, `SELECT count(*) FROM runs WHERE definition_id = $1 AND triggered_by = 'batch'`, jobID)
}

func setMaxQueuedRuns(t *testing.T, ctx context.Context, projectID string, limit int) {
	t.Helper()
	_, err := getTestDB(t).Pool.Exec(ctx, `INSERT INTO project_settings (project_id, max_queued_runs) VALUES ($1, $2)
		ON CONFLICT (project_id) DO UPDATE SET max_queued_runs = $2`, projectID, limit)
	require.NoError(t, err)
}

// pausingStore pauses the job right after the flusher listed its batches.
type pausingStore struct {
	*store.Queries

	pause func(context.Context) error
}

func (s *pausingStore) ListFlushableBatches(ctx context.Context, held store.HeldBatches) ([]store.FlushableBatch, error) {
	batches, err := s.Queries.ListFlushableBatches(ctx, held)
	return batches, errors.Join(err, s.pause(ctx))
}

// A pause stops every new run of a job. Triggers buffered before it are no exception: they wait for the resume.
func TestIntegration_RUNS167_BatchOfAPausedJobStartsNoRun(t *testing.T) {
	setup := func(t *testing.T) (context.Context, batchFixture, *domain.Job, store.ProjectScope) {
		t.Helper()
		ctx, f := newBatchFixture(t)
		job := intCreateJob(t, ctx, f.st, testutil.ID("proj-batch-paused"), batched)
		scope, err := store.NewProjectScope(job.ProjectID)
		require.NoError(t, err)
		seedDueBatches(t, ctx, job, 1, time.Minute)
		return ctx, f, job, scope
	}

	t.Run("TRIG-138 a batch due during a pause starts one run after the resume", func(t *testing.T) {
		ctx, f, job, scope := setup(t)
		require.NoError(t, f.st.PauseJob(ctx, scope, job.ID, "maintenance"))

		f.flush(t, ctx)

		assert.Zero(t, batchRuns(t, ctx, job.ID), "no run is created after the pause")
		assert.Equal(t, 1, bufferedItems(t, ctx, job.ID), "the items wait")

		require.NoError(t, f.st.ResumeJob(ctx, scope, job.ID))
		f.flush(t, ctx)
		f.flush(t, ctx)

		assert.Equal(t, 1, batchRuns(t, ctx, job.ID))
		assert.Zero(t, bufferedItems(t, ctx, job.ID))
	})

	t.Run("TRIG-139 a pause after the batch was listed keeps its items", func(t *testing.T) {
		ctx, f, job, scope := setup(t)
		st := &pausingStore{Queries: f.st, pause: func(ctx context.Context) error {
			return f.st.PauseJob(ctx, scope, job.ID, "maintenance")
		}}

		require.NoError(t, scheduler.NewBatchFlusher(st, f.q, time.Second).Job().RunOnce(ctx))

		assert.Zero(t, batchRuns(t, ctx, job.ID))
		assert.Equal(t, 1, bufferedItems(t, ctx, job.ID))
	})
}

// A batch whose window ends starts a run, so it passes the limits a debounced trigger that fires passes.
func TestIntegration_RUNS204_BatchFlushHoldsTheRunLimits(t *testing.T) {
	t.Run("due batches stop at the queued quota and go on when there is room", func(t *testing.T) {
		ctx, f := newBatchFixture(t)
		job := intCreateJob(t, ctx, f.st, testutil.ID("proj-batch-quota"), batched)
		setMaxQueuedRuns(t, ctx, job.ProjectID, 1)
		seedDueBatches(t, ctx, job, 5, time.Minute)

		f.flush(t, ctx)

		assert.Equal(t, 1, batchRuns(t, ctx, job.ID))
		assert.Equal(t, 4, bufferedItems(t, ctx, job.ID), "the other batches wait for room")

		setMaxQueuedRuns(t, ctx, job.ProjectID, 3)
		f.flush(t, ctx)

		assert.Equal(t, 3, batchRuns(t, ctx, job.ID))
		assert.Equal(t, 2, bufferedItems(t, ctx, job.ID))
	})

	t.Run("TRIG-140 the job rate limit holds that job and no other of the project", func(t *testing.T) {
		ctx, f := newBatchFixture(t)
		project := testutil.ID("proj-batch-rate")
		limited := intCreateJob(t, ctx, f.st, project, func(j *domain.Job) {
			batched(j)
			j.RateLimitMax, j.RateLimitWindowSecs = 1, 60
		})
		free := intCreateJob(t, ctx, f.st, project, batched)
		seedDueBatches(t, ctx, limited, 5, time.Hour)
		seedDueBatches(t, ctx, free, 5, time.Minute)

		f.flush(t, ctx)

		assert.Equal(t, 1, batchRuns(t, ctx, limited.ID))
		assert.Equal(t, 4, bufferedItems(t, ctx, limited.ID), "the other batches wait for the window to pass")
		assert.Equal(t, 5, batchRuns(t, ctx, free.ID))
	})

	t.Run("TRIG-141 a flush beside another admission counts its run", func(t *testing.T) {
		ctx, f := newBatchFixture(t)
		job := intCreateJob(t, ctx, f.st, testutil.ID("proj-batch-race"), batched)
		setMaxQueuedRuns(t, ctx, job.ProjectID, 1)
		seedDueBatches(t, ctx, job, 1, time.Minute)

		group := tasks.New(t)
		require.NoError(t, f.st.WithTx(ctx, func(ctx context.Context, tx store.DBTX) error {
			if err := store.LockProjectAdmission(ctx, tx, job.ProjectID); err != nil {
				return err
			}
			if err := f.q.EnqueueInTx(ctx, tx, &domain.JobRun{
				ID: intNewID(), JobID: job.ID, ProjectID: job.ProjectID,
				Status: domain.RunStateQueued, TriggeredBy: domain.TriggerManual, Attempt: 1,
			}); err != nil {
				return err
			}
			group.Go(func() {
				assert.NoError(t, scheduler.NewBatchFlusher(f.st, f.q, time.Second).Job().RunOnce(t.Context()))
			})
			assert.Eventually(t, func() bool {
				return intCount(t, t.Context(), `SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted`) == 1
			}, 10*time.Second, 10*time.Millisecond, "the flush waits for the admission")
			return nil
		}))
		group.Wait()

		assert.Zero(t, batchRuns(t, ctx, job.ID), "the one place is taken")
		assert.Equal(t, 1, bufferedItems(t, ctx, job.ID))
	})
}

func TestIntegration_TRIG091_ABatchFlushesWhenItsWindowEnds(t *testing.T) {
	ctx, f := newBatchFixture(t)
	hourly := func(j *domain.Job) { j.BatchWindowSecs, j.BatchMaxSize = 3600, 10 }
	job := intCreateJob(t, ctx, f.st, testutil.ID("proj-batch-window"), hourly)
	seedDueBatches(t, ctx, job, 1, 59*time.Minute)

	f.flush(t, ctx)

	assert.Zero(t, batchRuns(t, ctx, job.ID), "a small batch waits for its window")
	assert.Equal(t, 1, bufferedItems(t, ctx, job.ID))

	_, err := getTestDB(t).Pool.Exec(ctx, `UPDATE batch_buffer SET created_at = created_at - interval '1 minute' WHERE job_id = $1`, job.ID)
	require.NoError(t, err)
	f.flush(t, ctx)

	assert.Equal(t, 1, batchRuns(t, ctx, job.ID), "the window ended, so the small batch starts a run")
	assert.Zero(t, bufferedItems(t, ctx, job.ID))
}

// failAfterWriteQueue writes the run and then fails, as a connection lost before the commit does.
type failAfterWriteQueue struct{ queue.Queue }

func (q failAfterWriteQueue) EnqueueInTx(ctx context.Context, tx store.DBTX, run *domain.JobRun) error {
	if err := q.Queue.EnqueueInTx(ctx, tx, run); err != nil {
		return err
	}
	return errors.New("connection lost")
}

func TestIntegration_DUR372_AFailedFlushKeepsItsItems(t *testing.T) {
	ctx, f := newBatchFixture(t)
	job := intCreateJob(t, ctx, f.st, testutil.ID("proj-batch-failed"), batched)
	seedDueBatches(t, ctx, job, 1, time.Minute)

	failing := batchFixture{st: f.st, q: failAfterWriteQueue{f.q}}
	failing.flush(t, ctx)

	assert.Zero(t, batchRuns(t, ctx, job.ID))
	assert.Equal(t, 1, bufferedItems(t, ctx, job.ID), "the drain rolled back with the run")

	f.flush(t, ctx)

	assert.Equal(t, 1, batchRuns(t, ctx, job.ID))
	assert.Zero(t, bufferedItems(t, ctx, job.ID))
}
