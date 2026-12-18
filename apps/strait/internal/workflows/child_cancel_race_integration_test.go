//go:build integration

package workflows_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
	"strait/internal/workflows"
)

// WFL-267: the child of an invoke its parent stopped waiting for is canceled, also when the child moves to another
// state while its cancel is under way: its one timer is spent by the cancel, and no other comes.
func TestWFL267_AChildThatMovesDuringItsCancelIsCanceled(t *testing.T) {
	for _, tc := range []struct {
		name     string
		from, to domain.RunStateName
	}{
		{"a worker claims it", domain.RunStateQueued, domain.RunStateRunning},
		{"it starts to wait", domain.RunStateRunning, domain.RunStateWaiting},
		{"it is queued to try again", domain.RunStateRunning, domain.RunStateQueued},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			s := newSelectDB(t, "workflows-child-cancel-race")
			run := s.run(t)
			require.Equal(t, store.StepStateWaiting, s.open(t, run, 0, selectStep(s.childBranch(), eventBranch("go"))).State)
			s.fire(t)
			var child string
			require.NoError(t, s.pool.QueryRow(ctx,
				`SELECT child_run_id::text FROM workflow_run_waits WHERE run_id = $1 AND kind = 'invoke'`, run).Scan(&child))
			s.send(t, "go", `{}`)
			s.fire(t)
			_, err := s.pool.Exec(ctx, `UPDATE runs SET state = $2 WHERE id = $1`, child, string(tc.from))
			require.NoError(t, err)

			// The move of the child holds its row and has not committed.
			move, err := s.pool.Begin(ctx)
			require.NoError(t, err)
			defer func() { _ = move.Rollback(context.WithoutCancel(ctx)) }()
			_, err = move.Exec(ctx, `UPDATE runs SET state = $2 WHERE id = $1`, child, string(tc.to))
			require.NoError(t, err)

			cancels := workflows.NewChildCancels(s.q, nil)
			group := tasks.New(t)
			group.Go(func() {
				taken, err := cancels.FireTaken(ctx, func(ctx context.Context, q *store.Queries) ([]store.Timer, error) {
					return q.TakeDueTimers(ctx, cancels.TimerKinds(), 100)
				})
				assert.NoError(t, err)
				assert.Len(t, taken, 1)
			})
			require.Eventually(t, func() bool {
				var waiting bool
				err := s.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity
					WHERE datname = current_database() AND wait_event_type = 'Lock')`).Scan(&waiting)
				return err == nil && waiting
			}, 5*time.Second, 5*time.Millisecond)
			require.NoError(t, move.Commit(ctx))
			group.Wait()

			state, _ := s.runRow(t, child)
			assert.Equal(t, string(domain.RunStateCanceled), state, "no timer is left to cancel the child")
		})
	}
}
