//go:build integration

package usage_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
	"strait/internal/usage"
)

// Several runs admitted in one transaction, where the last stretch of a limit decides.
func TestAdmitSeveralRuns_USE205(t *testing.T) {
	t.Run("USE-205 batches of several runs on two nodes end and never pass the limit", func(t *testing.T) {
		const limit, batch = 500, 7
		project, other := newProject(), newProject()
		if other < project {
			project, other = other, project
		}
		fast := usage.LeaseOptions{Tick: 20 * time.Millisecond}
		first, _ := leasingNode(t, dailyLimit("500"), fast)
		second, _ := leasingNode(t, dailyLimit("500"), fast)
		var admitted atomic.Int64
		wg := tasks.New(t)
		for caller := range 8 {
			node := first
			if caller%2 == 1 {
				node = second
			}
			wg.Go(func() {
				for admitted.Load() <= limit+batch {
					err := inTx(t, func(tx pgx.Tx) error {
						for _, p := range []string{project, other} {
							if _, err := node.Admit(t.Context(), tx, p, usage.MeterRuns, batch); err != nil {
								return err
							}
						}
						return nil
					})
					if _, over := errors.AsType[*usage.OverLimitError](err); over {
						return
					}
					if err != nil {
						t.Errorf("unexpected error: %v", err)
						return
					}
					admitted.Add(batch)
				}
			})
		}
		wg.Wait()

		assert.EqualValues(t, limit/batch*batch, admitted.Load(), "every batch that fits is admitted")
		assert.Equal(t, admitted.Load(), counted(t, project))
		assert.Equal(t, admitted.Load(), counted(t, other))
	})

	t.Run("USE-205 a transaction that admits one run at a time stops at the limit and leaves nothing when it rolls back", func(t *testing.T) {
		project := newProject()
		node, _ := leasingNode(t, dailyLimit("200"), quiet)
		used := warm(t, node, project)
		ctx := context.WithoutCancel(t.Context())
		fill := func(tx pgx.Tx) (n int64) {
			for {
				_, err := node.Admit(ctx, tx, project, usage.MeterRuns, 1)
				if err != nil {
					var over *usage.OverLimitError
					require.ErrorAs(t, err, &over)
					return n
				}
				n++
			}
		}

		tx, err := testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		assert.Equal(t, 200-used, fill(tx), "the leased and the exact admissions add up to the limit")
		require.NoError(t, tx.Rollback(ctx))
		assert.Equal(t, used, counted(t, project))

		tx, err = testDB.Pool.Begin(ctx)
		require.NoError(t, err)
		assert.Equal(t, 200-used, fill(tx), "the room of the transaction that rolled back is free again")
		require.NoError(t, tx.Commit(ctx))
		assert.EqualValues(t, 200, counted(t, project))
	})
}
