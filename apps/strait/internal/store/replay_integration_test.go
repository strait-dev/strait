//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// replayInStore replays original through the store's transaction, inserting the
// new run directly in place of the queue.
func replayInStore(ctx context.Context, q *store.Queries, job *domain.Job, original string) (*domain.JobRun, error) {
	scope, err := store.NewProjectScope(job.ProjectID)
	if err != nil {
		return nil, err
	}
	replay := baseRun(job, newID())
	replay.ReplayOfRunID = original
	err = q.ReplayDeadLetter(ctx, scope, original, nil, func(txCtx context.Context, tx store.DBTX) error {
		insert, err := store.PrepareRunInsert(replay)
		if err != nil {
			return err
		}
		return store.InsertRun(txCtx, tx, replay, insert)
	})
	return replay, err
}

func TestReplayOfADeadLetter(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)

	seed := func(t *testing.T) (*domain.Job, *domain.JobRun) {
		t.Helper()
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-replay-"+newID()))
		run := baseRun(job, newID())
		run.Status = domain.RunStateDeadLetter
		run.FailureReason = domain.FailureReasonJobError
		require.NoError(t, q.CreateRun(ctx, run))
		return job, run
	}
	row := func(t *testing.T, id string) string {
		t.Helper()
		var value string
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT to_jsonb(r)::text FROM runs r WHERE id = $1`, id).Scan(&value))
		return value
	}
	depth := func(t *testing.T, job *domain.Job) int {
		t.Helper()
		got, err := q.DLQDepth(ctx, job.ProjectID, job.ID)
		require.NoError(t, err)
		return got
	}

	t.Run("RUNS-144 RUNS-174 the replay is a new linked run and the original is not written", func(t *testing.T) {
		job, original := seed(t)
		before := row(t, original.ID)
		require.Equal(t, 1, depth(t, job))

		replay, err := replayInStore(ctx, q, job, original.ID)
		require.NoError(t, err)

		assert.Equal(t, before, row(t, original.ID))
		got, err := q.GetRun(ctx, replay.ID)
		require.NoError(t, err)
		assert.Equal(t, original.ID, got.ReplayOfRunID)
		assert.Equal(t, domain.RunStateQueued, got.Status)
		assert.Equal(t, 1, got.Attempt)
		assert.Equal(t, 0, depth(t, job), "a replayed dead letter has left the queue")
		listed, err := q.ListDeadLetterRunsScoped(ctx, scopedProject(job.ProjectID), 10, nil)
		require.NoError(t, err)
		assert.Empty(t, listed)
	})

	t.Run("a dead letter is replayed from the queue once", func(t *testing.T) {
		job, original := seed(t)
		_, err := replayInStore(ctx, q, job, original.ID)
		require.NoError(t, err)

		second, err := replayInStore(ctx, q, job, original.ID)

		require.ErrorIs(t, err, store.ErrRunAlreadyReplayed)
		_, err = q.GetRun(ctx, second.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
	})

	t.Run("RUNS-179 concurrent replays from the queue make one run", func(t *testing.T) {
		job, original := seed(t)
		errs := make([]error, 8)
		var wg conc.WaitGroup
		for i := range errs {
			wg.Go(func() { _, errs[i] = replayInStore(ctx, q, job, original.ID) })
		}
		wg.Wait()

		succeeded := 0
		for _, err := range errs {
			if err == nil {
				succeeded++
				continue
			}
			require.ErrorIs(t, err, store.ErrRunAlreadyReplayed)
		}
		assert.Equal(t, 1, succeeded)
		var replays int
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM runs WHERE replay_of_run_id = $1`, original.ID).Scan(&replays))
		assert.Equal(t, 1, replays)
	})

	t.Run("a replay that cannot be created leaves the dead letter queued for another try", func(t *testing.T) {
		job, original := seed(t)
		scope, err := store.NewProjectScope(job.ProjectID)
		require.NoError(t, err)
		refused := errors.New("enqueue refused")

		err = q.ReplayDeadLetter(ctx, scope, original.ID, nil, func(context.Context, store.DBTX) error { return refused })

		require.ErrorIs(t, err, refused)
		assert.Equal(t, 1, depth(t, job))
	})

	t.Run("only a dead letter of the scope is replayed", func(t *testing.T) {
		job, original := seed(t)
		queued := mustCreateRun(t, ctx, q, job)
		_, err := replayInStore(ctx, q, job, queued.ID)
		require.ErrorIs(t, err, store.ErrRunConflict)

		other := mustCreateJob(t, ctx, q, testutil.ID("project-replay-other-"+newID()))
		_, err = replayInStore(ctx, q, other, original.ID)
		require.ErrorIs(t, err, store.ErrRunNotFound)
		assert.Equal(t, 1, depth(t, job))
	})

	t.Run("RUNS-180 the replay keeps the original's root run", func(t *testing.T) {
		mustClean(t, ctx)
		job := mustCreateJob(t, ctx, q, testutil.ID("project-replay-root"))
		parent := mustCreateRun(t, ctx, q, job)
		child := baseRun(job, newID())
		child.ParentRunID = parent.ID
		child.Status = domain.RunStateDeadLetter
		child.FailureReason = domain.FailureReasonJobError
		finished := time.Now().UTC()
		child.FinishedAt = &finished
		require.NoError(t, q.CreateRun(ctx, child))

		replay, err := replayInStore(ctx, q, job, child.ID)
		require.NoError(t, err)

		var root, parentID string
		require.NoError(t, testDB.Pool.QueryRow(ctx,
			`SELECT COALESCE(root_run_id::text, ''), COALESCE(parent_run_id::text, '') FROM runs WHERE id = $1`,
			replay.ID).Scan(&root, &parentID))
		assert.Equal(t, parent.ID, root)
		assert.Empty(t, parentID, "a replay is not a child of the original's parent")
	})
}
