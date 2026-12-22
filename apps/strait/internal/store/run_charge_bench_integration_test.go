//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

const (
	chargeBenchBatch = 50
	// benchClaim is the claim generation the seeded runs are held under.
	benchClaim = 7
)

// BenchmarkRunChargeEndings ends batches of runs that made a call, through the statements that end
// most of them: the finish batch of the executor, whose moves name their claims, the batch of run
// timeouts, whose moves name none, and the bulk cancel. Each records the compute cost of the runs it
// ends. Setup is outside the measurement.
func BenchmarkRunChargeEndings(b *testing.B) {
	ctx := context.Background()
	counter := &testutil.RoundTrips{}
	pool, err := testDB.TracedPool(ctx, counter)
	require.NoError(b, err)
	b.Cleanup(pool.Close)
	q, seed := store.New(pool), store.New(testDB.Pool)

	endBatch := func(to domain.RunStateName, claim int64) func(b *testing.B, ids []string) {
		return func(b *testing.B, ids []string) {
			b.Helper()
			moves := make([]store.RunMove, len(ids))
			for i, id := range ids {
				moves[i] = store.RunMove{
					RunID: id, From: domain.RunStateRunning, To: to, Claim: claim,
					Fields: store.RunFields{FinishedAt: store.WriteTime(time.Now())},
					Charge: &store.RunCharge{},
				}
			}
			results, err := q.MoveRuns(ctx, moves)
			require.NoError(b, err)
			for _, moveErr := range results {
				require.NoError(b, moveErr)
			}
		}
	}

	for _, tc := range []struct {
		name string
		end  func(b *testing.B, ids []string)
	}{
		{"finish-batch", endBatch(domain.RunStateCompleted, benchClaim)},
		{"timeout-batch", endBatch(domain.RunStateTimedOut, 0)},
		{"bulk-cancel", func(b *testing.B, ids []string) {
			b.Helper()
			canceled, err := q.BulkCancelRuns(ctx, ids, time.Now(), "bench")
			require.NoError(b, err)
			require.Len(b, canceled, len(ids))
		}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			require.NoError(b, testDB.CleanTables(ctx))
			job := baseJob(newID(), testutil.ID("project-charge-bench"))
			require.NoError(b, seed.CreateJob(ctx, job))
			b.ReportAllocs()
			counter.Reset()

			for b.Loop() {
				b.StopTimer()
				ids := make([]string, chargeBenchBatch)
				for i := range ids {
					run := baseRun(job, newID())
					run.Status = domain.RunStateRunning
					require.NoError(b, seed.CreateRun(ctx, run))
					ids[i] = run.ID
				}
				_, err := testDB.Pool.Exec(ctx, `UPDATE runs SET ready_generation = $2 WHERE id = ANY($1)`, ids, benchClaim)
				require.NoError(b, err)
				b.StartTimer()

				tc.end(b, ids)
			}
			counter.Report(b, b.N)
		})
	}
}
