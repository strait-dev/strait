//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

// One small pool serves the lock sessions of every elected loop. Housekeeping
// passes can run for minutes, and the loops that release debounced and batched
// work run every second. The schedule leader and the queue ticker hold a session all
// the time.
func TestLongPassesLeaveLockSessionsToTheOthers_DB115(t *testing.T) {
	ctx := context.Background()
	const conns, resident, long = 6, 2, 8
	const turns = (conns - resident) / 2
	db, err := testutil.SetupSharedTestDB(ctx, "../../migrations", "store")
	require.NoError(t, err)
	cfg := db.Pool.Config().Copy()
	cfg.MaxConns = conns
	locks, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(locks.Close)
	queries := store.New(db.Pool)
	queries.SetLockSessionPool(locks)

	passes := tasks.New(t)
	finish := make(chan struct{})
	leading := make(chan struct{}, resident)
	for i := range resident {
		passes.Go(func() {
			acquired, err := queries.RunWithAdvisoryLock(ctx, int64(990_200+i), func(context.Context) error {
				leading <- struct{}{}
				<-finish
				return nil
			})
			assert.NoError(t, err)
			assert.True(t, acquired)
		})
	}
	for range resident {
		<-leading
	}
	ran := make(chan struct{}, long)
	for i := range long {
		passes.Go(func() {
			acquired, err := queries.RunWithAdvisoryLock(store.WithLongPass(ctx), int64(990_000+i), func(context.Context) error {
				ran <- struct{}{}
				<-finish
				return nil
			})
			assert.NoError(t, err)
			assert.True(t, acquired)
		})
	}
	for range turns {
		<-ran
	}
	time.Sleep(200 * time.Millisecond)

	short, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	started := time.Now()
	acquired, err := queries.RunWithAdvisoryLock(short, 990_100, func(context.Context) error { return nil })
	t.Logf("with %d long passes a short one waited %s", long, time.Since(started))
	close(finish)
	passes.Wait()

	require.NoError(t, err)
	assert.True(t, acquired)
	assert.Len(t, ran, long-turns, "every long pass had its turn")
}
