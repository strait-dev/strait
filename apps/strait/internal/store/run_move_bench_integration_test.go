//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// BenchmarkRunMoveCompleted is the move of a running run to completed, the statement every
// finished run goes through, by what the run is to its parent, and by whether the mover names the
// claim it holds, as the holder of a run does. The runs are made before the timer starts, so only
// the moves are timed and counted.
func BenchmarkRunMoveCompleted(b *testing.B) {
	ctx := context.Background()

	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	q := store.New(pool)

	require.NoError(b, testDB.CleanTables(ctx))
	job := baseJob(newID(), testutil.ID("project-move-bench"))
	require.NoError(b, q.CreateJob(ctx, job))

	for _, tc := range []struct {
		name   string
		parent bool
		claim  int64
	}{
		{"no_parent", false, benchClaim},
		{"parent_nobody_awaits", true, benchClaim},
		{"no_claim", false, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			var parentID string
			if tc.parent {
				parent := baseRun(job, newID())
				parent.Status = domain.RunStateRunning
				require.NoError(b, q.CreateRun(ctx, parent))
				parentID = parent.ID
			}
			var ids []string
			fill := func(n int) {
				first := len(ids)
				for range n {
					run := baseRun(job, newID())
					run.Status = domain.RunStateRunning
					if parentID != "" {
						run.ParentRunID = parentID
					}
					require.NoError(b, q.CreateRun(ctx, run))
					ids = append(ids, run.ID)
				}
				_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET ready_generation = $2 WHERE id = ANY($1)`, ids[first:], benchClaim)
				require.NoError(b, err)
			}
			fill(2000)
			counter.Reset()
			b.ReportAllocs()

			i := 0
			for b.Loop() {
				if i == len(ids) {
					b.StopTimer()
					fill(2000)
					b.StartTimer()
				}
				require.NoError(b, q.UpdateRunStatus(store.WithRunClaim(ctx, ids[i], tc.claim), ids[i], domain.RunStateRunning, domain.RunStateCompleted, nil))
				i++
			}
			counter.Report(b, b.N)
		})
	}
}
