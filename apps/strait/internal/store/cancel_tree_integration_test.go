//go:build integration

package store_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// runStates is the state of each run, in the order of ids.
func runStates(t *testing.T, ctx context.Context, ids ...string) []domain.RunStateName {
	t.Helper()
	return lo.Map(ids, func(id string, _ int) domain.RunStateName {
		var state domain.RunStateName
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, id).Scan(&state))
		return state
	})
}

func TestCancelOfARunTree(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-cancel-tree"))
	other := mustCreateJob(t, ctx, q, testutil.ID("project-cancel-tree-other"))

	newRun := func(t *testing.T, job *domain.Job, state domain.RunStateName, parent string) string {
		t.Helper()
		run := baseRun(job, newID())
		run.Status = state
		run.ParentRunID = parent
		require.NoError(t, q.CreateRun(ctx, run))
		return run.ID
	}
	const running, queued, canceled = domain.RunStateRunning, domain.RunStateQueued, domain.RunStateCanceled

	t.Run("RUNS-477 a tree of more than 20 levels is canceled to its end", func(t *testing.T) {
		root := newRun(t, job, running, "")
		below := make([]string, 0, 30)
		for parent := root; len(below) < cap(below); parent = below[len(below)-1] {
			below = append(below, newRun(t, job, running, parent))
		}
		require.NoError(t, q.UpdateRunStatus(ctx, below[10], running, domain.RunStateCompleted, nil))

		got, err := q.CancelDescendantsOfRunsScoped(ctx, scopedProject(job.ProjectID), []string{root}, time.Now(), "stop")
		require.NoError(t, err)
		assert.Equal(t, store.CanceledDescendants{Count: 29, JobIDs: []string{job.ID}}, got)

		states := lo.CountValues(runStates(t, ctx, below...))
		assert.Equal(t, map[domain.RunStateName]int{canceled: 29, domain.RunStateCompleted: 1}, states)
	})

	t.Run("RUNS-478 a run spawned while the cancel waits for its parent is canceled too", func(t *testing.T) {
		for _, parentEnds := range []bool{false, true} {
			root := newRun(t, job, running, "")
			child := newRun(t, job, running, root)

			// The spawn holds the child until it commits. The child may also finish in between.
			spawn, err := testDB.Pool.Begin(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = spawn.Rollback(context.Background()) })
			_, err = spawn.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, child)
			require.NoError(t, err)
			grandchild := baseRun(job, newID())
			grandchild.ParentRunID = child
			require.NoError(t, store.New(spawn).CreateRun(ctx, grandchild))
			if parentEnds {
				require.NoError(t, store.New(spawn).UpdateRunStatus(ctx, child, running, domain.RunStateCompleted, nil))
			}

			var cancelErr error
			wg := tasks.New(t)
			wg.Go(func() {
				_, cancelErr = q.CancelDescendantsOfRuns(ctx, []string{root}, time.Now(), "stop")
			})
			require.Eventually(t, func() bool { return lockWaiters(t, ctx) >= 1 }, 10*time.Second, 10*time.Millisecond,
				"the cancel did not wait for the child")
			require.NoError(t, spawn.Commit(ctx))
			wg.Wait()

			require.NoError(t, cancelErr)
			wantChild := lo.Ternary(parentEnds, domain.RunStateCompleted, canceled)
			assert.Equal(t, []domain.RunStateName{wantChild, canceled}, runStates(t, ctx, child, grandchild.ID), "child finished: %v", parentEnds)
		}
	})

	t.Run("RUNS-479 a cancel within a project leaves the runs of another and what is below them", func(t *testing.T) {
		root := newRun(t, job, running, "")
		own := newRun(t, job, queued, root)
		foreign := newRun(t, other, running, root)
		foreignChild := newRun(t, other, queued, foreign)

		got, err := q.CancelDescendantsOfRunsScoped(ctx, scopedProject(job.ProjectID), []string{root}, time.Now(), "stop")
		require.NoError(t, err)
		assert.EqualValues(t, 1, got.Count)
		assert.Equal(t, []domain.RunStateName{canceled, running, queued}, runStates(t, ctx, own, foreign, foreignChild))
	})
}

// A parent G waits for its child P. The cancel of G moves G and then P, in one transaction. Without the
// lock of the whole tree first, it would hold G and wait for the counter of G, which the end of P holds
// while it waits for G.
func TestCancelOfARunTreeBesideTheEndOfAnAwaitedChild(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-cancel-tree-order"))
	scope := scopedProject(job.ProjectID)

	running := domain.RunStateRunning
	parent := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running})
	require.NoError(t, q.UpdateRunStatus(ctx, parent.ID, running, domain.RunStateWaiting, nil))
	kid := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running, ParentRunID: &parent.ID})
	testutil.MustAwaitChild(t, ctx, q, parent, kid.ID)

	// The end of the child waits for the counter of the parent behind this transaction.
	counter, err := testDB.Pool.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = counter.Rollback(context.Background()) })
	_, err = counter.Exec(ctx, `SELECT 1 FROM run_child_waits WHERE run_id = $1 FOR UPDATE`, parent.ID)
	require.NoError(t, err)

	wg := tasks.New(t)
	var endErr, cancelErr error
	var canceled atomic.Bool
	wg.Go(func() {
		endErr = q.UpdateRunStatus(ctx, kid.ID, running, domain.RunStateCompleted, map[string]any{"finished_at": time.Now()})
	})
	require.Eventually(t, func() bool { return lockWaiters(t, ctx) >= 1 }, 10*time.Second, 10*time.Millisecond,
		"the end of the child did not wait for the counter")

	// One try: a transaction that Postgres picks to break a deadlock must show.
	wg.Go(func() {
		cancelErr = cancelTreeOnce(ctx, testDB.Pool, scope, parent.ID)
		canceled.Store(true)
	})
	require.Eventually(t, func() bool { return canceled.Load() || lockWaiters(t, ctx) >= 2 }, 10*time.Second, 10*time.Millisecond,
		"the cancel neither finished nor waited")
	require.NoError(t, counter.Commit(ctx))
	wg.Wait()

	require.NoError(t, endErr, "RUNS-480 the end of the child")
	require.NoError(t, cancelErr, "RUNS-480 the cancel of the tree")
	assert.Equal(t, []domain.RunStateName{domain.RunStateCanceled, domain.RunStateCompleted}, runStates(t, ctx, parent.ID, kid.ID))
}

// cancelTreeOnce cancels a run and what is below it as pipelines.StepCallback does, without its retry.
func cancelTreeOnce(ctx context.Context, pool *pgxpool.Pool, scope store.ProjectScope, id string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.WithoutCancel(ctx)) }()
	q := store.New(tx)
	if err := q.LockRunTreesScoped(ctx, scope, []string{id}); err != nil {
		return err
	}
	if _, err := q.BulkCancelRunsScoped(ctx, scope, []string{id}, time.Now(), "stop"); err != nil {
		return err
	}
	if _, err := q.CancelDescendantsOfRunsScoped(ctx, scope, []string{id}, time.Now(), "stop"); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// A completion, a cancel and a run timeout all end runs through a set move. Whichever commits first
// stands, and the run has one end.
func TestSetMovesThatEndTheSameRuns(t *testing.T) {
	ctx := context.Background()
	q := mustStore(t)
	mustClean(t, ctx)
	job := mustCreateJob(t, ctx, q, testutil.ID("project-ends-race"))
	const runsPerRound, rounds = 8, 10

	for range rounds {
		ids := lo.Times(runsPerRound, func(int) string {
			run := baseRun(job, newID())
			run.Status = domain.RunStateRunning
			require.NoError(t, q.CreateRun(ctx, run))
			return run.ID
		})
		moveTo := func(to domain.RunStateName) []error {
			results, err := q.MoveRuns(ctx, lo.Map(ids, func(id string, _ int) store.RunMove {
				return store.RunMove{RunID: id, From: domain.RunStateRunning, To: to, Fields: store.RunFields{FinishedAt: store.WriteTime(time.Now())}}
			}))
			if err != nil {
				return lo.Times(len(ids), func(int) error { return err })
			}
			return results
		}

		var completed, timedOut []error
		var canceled []store.BulkCancelResult
		var cancelErr error
		wg := tasks.New(t)
		wg.Go(func() { completed = moveTo(domain.RunStateCompleted) })
		wg.Go(func() { timedOut = moveTo(domain.RunStateTimedOut) })
		wg.Go(func() { canceled, cancelErr = q.BulkCancelRuns(ctx, ids, time.Now(), "stop") })
		wg.Wait()
		require.NoError(t, cancelErr)

		canceledIDs := lo.Map(canceled, func(r store.BulkCancelResult, _ int) string { return r.ID })
		for i, id := range ids {
			winners := map[domain.RunStateName]bool{
				domain.RunStateCompleted: completed[i] == nil,
				domain.RunStateTimedOut:  timedOut[i] == nil,
				domain.RunStateCanceled:  lo.Contains(canceledIDs, id),
			}
			won := lo.Keys(lo.PickBy(winners, func(_ domain.RunStateName, ok bool) bool { return ok }))
			require.Len(t, won, 1, "RUNS-481 exactly one end is taken: completed %v, timed out %v", completed[i], timedOut[i])
			assert.Equal(t, won, runStates(t, ctx, id), "RUNS-481 the end that was taken stands")
		}
	}
}
