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

// BenchmarkMoveRunsChainRecord completes a batch of running runs. The move that ends a run looks
// for a chain target on its job and, when it finds one, writes the pending-chain row in the same
// statement. The sub-benchmarks separate the two costs: a job with no chain, where the move only
// pays the lookup, and a job that chains. Setup is outside the measurement.
func BenchmarkMoveRunsChainRecord(b *testing.B) {
	ctx := context.Background()
	q := store.New(testDB.Pool)
	const batch = 50

	for _, tc := range []struct {
		name  string
		chain bool
	}{
		{"no-chain", false},
		{"chains", true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			require.NoError(b, testDB.CleanTables(ctx))
			target := baseJob(newID(), testutil.ID("project-chain-bench"))
			require.NoError(b, q.CreateJob(ctx, target))
			job := baseJob(newID(), target.ProjectID)
			if tc.chain {
				job.OnCompleteTriggerJob = target.Slug
			}
			require.NoError(b, q.CreateJob(ctx, job))
			b.ReportAllocs()

			for b.Loop() {
				b.StopTimer()
				moves := make([]store.RunMove, batch)
				for i := range moves {
					run := baseRun(job, newID())
					run.Status = domain.RunStateRunning
					require.NoError(b, q.CreateRun(ctx, run))
					moves[i] = store.RunMove{
						RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateCompleted,
						Fields: map[string]any{"finished_at": time.Now()},
					}
				}
				b.StartTimer()

				results, err := q.MoveRuns(ctx, moves)
				require.NoError(b, err)
				for _, moveErr := range results {
					require.NoError(b, moveErr)
				}
			}
		})
	}
}
