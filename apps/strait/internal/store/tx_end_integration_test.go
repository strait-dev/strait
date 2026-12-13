//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
)

// What waits for a commit runs only when its work is stored, and never while the
// transaction still holds its connection.
func TestAfterCommitRunsWhenTheWorkIsStored(t *testing.T) {
	ctx := t.Context()
	pool := appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, nil)
	q := store.NewWithContextRouting(pool)
	refused := errors.New("refused")
	inTx := map[string]func(context.Context, func(context.Context) error) error{
		"RunInTx": func(ctx context.Context, fn func(context.Context) error) error {
			return q.RunInTx(ctx, func(ctx context.Context, _ *store.Queries) error { return fn(ctx) })
		},
		"WithTx": func(ctx context.Context, fn func(context.Context) error) error {
			return q.WithTx(ctx, func(ctx context.Context, _ store.DBTX) error { return fn(ctx) })
		},
	}
	savepoints := map[string]func(context.Context, func(context.Context) error) error{
		"RunInTx": inTx["RunInTx"],
		"WithTx":  inTx["WithTx"],
		"WithSavepoint": func(ctx context.Context, fn func(context.Context) error) error {
			tx, ok := store.TxFromContext(ctx)
			if !ok {
				return errors.New("no transaction")
			}
			return store.WithSavepoint(ctx, tx, func(ctx context.Context, _ store.DBTX) error { return fn(ctx) })
		},
	}

	for name, run := range inTx {
		t.Run("DB-151 "+name+" runs it after the commit, on no connection", func(t *testing.T) {
			ran := 0
			require.NoError(t, run(ctx, func(txCtx context.Context) error {
				assert.True(t, store.HoldsConnection(txCtx))
				store.AfterCommit(txCtx, func(context.Context) {
					ran++
					assert.Zero(t, pool.Stat().AcquiredConns())
				})
				assert.Zero(t, ran, "before the commit")
				return nil
			}))
			assert.Equal(t, 1, ran)
		})

		t.Run("DB-151 "+name+" drops it with a rollback", func(t *testing.T) {
			ran := false
			require.ErrorIs(t, run(ctx, func(txCtx context.Context) error {
				store.AfterCommit(txCtx, func(context.Context) { ran = true })
				return refused
			}), refused)
			assert.False(t, ran)
		})

		for nested, savepoint := range savepoints {
			t.Run("DB-151 "+nested+" in "+name+" waits for the outer commit, and is dropped with its savepoint", func(t *testing.T) {
				var ran []string
				require.NoError(t, run(ctx, func(txCtx context.Context) error {
					require.NoError(t, savepoint(txCtx, func(spCtx context.Context) error {
						store.AfterCommit(spCtx, func(context.Context) { ran = append(ran, "kept") })
						return nil
					}))
					require.ErrorIs(t, savepoint(txCtx, func(spCtx context.Context) error {
						store.AfterCommit(spCtx, func(context.Context) { ran = append(ran, "undone") })
						return refused
					}), refused)
					assert.Empty(t, ran, "before the outer commit")
					return nil
				}))
				assert.Equal(t, []string{"kept"}, ran)
			})

			t.Run("DB-151 "+nested+" in "+name+" hands on what it read, unless it rolls back", func(t *testing.T) {
				require.NoError(t, run(ctx, func(txCtx context.Context) error {
					store.RememberInTx(txCtx, "before", 1)
					require.NoError(t, savepoint(txCtx, func(spCtx context.Context) error {
						value, ok := store.RecallInTx(spCtx, "before")
						assert.True(t, ok)
						assert.Equal(t, 1, value)
						store.RememberInTx(spCtx, "kept", 2)
						return nil
					}))
					require.ErrorIs(t, savepoint(txCtx, func(spCtx context.Context) error {
						store.RememberInTx(spCtx, "undone", 3)
						return refused
					}), refused)
					_, kept := store.RecallInTx(txCtx, "kept")
					_, undone := store.RecallInTx(txCtx, "undone")
					assert.True(t, kept)
					assert.False(t, undone)
					return nil
				}))
				_, after := store.RecallInTx(ctx, "kept")
				assert.False(t, after)
			})
		}
	}

	t.Run("DB-151 a request holds its connection until its transaction ends", func(t *testing.T) {
		projects, _ := requestTxProjects(t, ctx)
		for _, end := range []func(pgx.Tx) error{
			func(tx pgx.Tx) error { return tx.Commit(ctx) },
			func(tx pgx.Tx) error { return tx.Rollback(ctx) },
		} {
			tx, err := store.BeginRequestTx(ctx, pool, projects[0])
			require.NoError(t, err)
			savepoint, err := tx.Begin(ctx)
			require.NoError(t, err)
			bound, nested := store.ContextWithTx(ctx, tx), store.ContextWithTx(ctx, savepoint)
			assert.True(t, store.HoldsConnection(bound))
			assert.True(t, store.HoldsConnection(nested))
			assert.False(t, store.HoldsConnection(store.ContextWithoutTx(bound)))
			require.NoError(t, savepoint.Commit(ctx))

			require.NoError(t, end(tx))

			assert.False(t, store.HoldsConnection(bound))
			assert.False(t, store.HoldsConnection(nested))
		}
		assert.False(t, store.HoldsConnection(ctx))
	})
}
