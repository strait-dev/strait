//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/store"
	"strait/internal/testutil"
)

// Batches that share jobs take their row locks in one order, so none of them is
// aborted as the loser of a deadlock. Without that order, an UPDATE that follows
// a row another batch just moved locks the rows in a different order than its
// neighbour.
func TestBatchUpdateJobsEnabled_ConcurrentOverlappingBatches(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	seed := mustStore(t)

	// The shared test pool has 4 connections; writers need their own to overlap.
	cfg := testDB.Pool.Config()
	cfg.MaxConns = 16
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	q := store.New(pool)

	projectID := testutil.ID("project-batch-enabled-concurrent")
	ids := make([]string, 20)
	for i := range ids {
		job := baseJob(newID(), projectID)
		require.NoError(t, seed.CreateJob(ctx, job))
		ids[i] = job.ID
	}

	const (
		writers   = 10
		perWriter = 50
		window    = 12
	)
	// Even writers name every job, odd writers a window that overlaps its neighbours'.
	batch := func(writer int) []string {
		if writer%2 == 0 {
			return ids
		}
		part := make([]string, window)
		for i := range part {
			part[i] = ids[(writer*2+i)%len(ids)]
		}
		return part
	}

	t.Run("REST-440 concurrent batches of overlapping jobs never deadlock", func(t *testing.T) {
		for _, enabled := range []bool{false, true} {
			var wg conc.WaitGroup
			for writer := range writers {
				wg.Go(func() {
					want := batch(writer)
					for range perWriter {
						updated, err := q.BatchUpdateJobsEnabled(ctx, scopedProject(projectID), want, enabled)
						if !assert.NoError(t, err) {
							return
						}
						assert.EqualValues(t, len(want), updated)
					}
				})
			}
			wg.Wait()
			require.False(t, t.Failed())

			var matching int
			require.NoError(t, testDB.Pool.QueryRow(ctx,
				`SELECT COUNT(*) FROM jobs WHERE id = ANY($1) AND enabled = $2`,
				ids, enabled).Scan(&matching))
			require.Equal(t, len(ids), matching)
		}
	})
}
