//go:build integration

package store_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// lockWaiters is how many statements wait for a lock now.
func lockWaiters(t *testing.T, ctx context.Context) int {
	t.Helper()
	var waiting int
	require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND wait_event_type = 'Lock'`).Scan(&waiting))
	return waiting
}

// RUNS-269: the statement that ends an awaited child takes the parent's rows in the order of the
// statements that move runs in bulk, whatever order the child's own statement reaches them in.
//
// A parent G waits for its child P. A bulk cancel of G and P locks them in id order, G first. The
// end of P locks P as the run it moves, then takes the counter and the row of G. Held apart at the
// counter, the two meet at G and P, each wanting the row the other holds.
func TestEndOfAwaitedChildAndBulkMoveOfBothInOppositeOrders(t *testing.T) {
	ends := map[string]func(ctx context.Context, q *store.Queries, parentID, kidID string) error{
		"single move": func(ctx context.Context, q *store.Queries, _, kidID string) error {
			return q.UpdateRunStatus(ctx, kidID, domain.RunStateRunning, domain.RunStateCompleted,
				map[string]any{"finished_at": time.Now()})
		},
		"bulk move of the child": func(ctx context.Context, q *store.Queries, _, kidID string) error {
			_, err := q.BulkCancelRuns(ctx, []string{kidID}, time.Now(), "stop")
			return err
		},
		"bulk move of the children of the parent": func(ctx context.Context, q *store.Queries, parentID, _ string) error {
			_, err := q.CancelChildRunsByParentIDs(ctx, []string{parentID}, time.Now(), "stop")
			return err
		},
	}
	for name, end := range ends {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			q := mustStore(t)
			mustClean(t, ctx)

			running := domain.RunStateRunning
			job := mustCreateJob(t, ctx, q, testutil.ID("project-child-end-order"))
			parent := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running})
			require.NoError(t, q.UpdateRunStatus(ctx, parent.ID, domain.RunStateRunning, domain.RunStateWaiting, nil))
			kid := testutil.MustCreateRun(t, ctx, q, job, &testutil.RunOpts{Status: &running, ParentRunID: &parent.ID})
			testutil.MustAwaitChild(t, ctx, q, parent, kid.ID)
			require.Less(t, parent.ID, kid.ID, "a parent is older than its child, so a bulk statement takes it first")

			// The end of the child waits for the counter of the parent behind this transaction.
			counter, err := testDB.Pool.Begin(ctx)
			require.NoError(t, err)
			t.Cleanup(func() { _ = counter.Rollback(context.Background()) })
			_, err = counter.Exec(ctx, `SELECT 1 FROM run_child_waits WHERE run_id = $1 FOR UPDATE`, parent.ID)
			require.NoError(t, err)

			var endErr, cancelErr error
			var canceled atomic.Bool
			var wg conc.WaitGroup
			wg.Go(func() { endErr = end(ctx, q, parent.ID, kid.ID) })
			require.Eventually(t, func() bool { return lockWaiters(t, ctx) >= 1 }, 10*time.Second, 10*time.Millisecond,
				"the end of the child did not wait for the counter")

			wg.Go(func() {
				_, cancelErr = q.BulkCancelRuns(ctx, []string{parent.ID, kid.ID}, time.Now(), "stop")
				canceled.Store(true)
			})
			// The cancel either waits for the counter behind the end of the child, or finishes
			// because the end of the child holds nothing yet.
			require.Eventually(t, func() bool { return canceled.Load() || lockWaiters(t, ctx) >= 2 }, 10*time.Second, 10*time.Millisecond,
				"the bulk cancel neither finished nor waited")

			require.NoError(t, counter.Commit(ctx))
			wg.Wait()

			for _, err := range []error{endErr, cancelErr} {
				var pgErr *pgconn.PgError
				assert.False(t, errors.As(err, &pgErr) && pgErr.Code == "40P01", "RUNS-269 a statement was chosen as the victim of a deadlock: %v", err)
			}
			require.NoError(t, cancelErr)
			var state domain.RunStateName
			require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT state FROM runs WHERE id = $1`, parent.ID).Scan(&state))
			assert.Equal(t, domain.RunStateCanceled, state, "the cancel of the parent stands")
		})
	}
}
