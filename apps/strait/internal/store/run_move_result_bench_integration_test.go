//go:build integration

package store_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

// largeResult is a JSON document of about size bytes: an array of small records, which Postgres
// has to parse and store as jsonb, as it does a real worker result.
func largeResult(size int) json.RawMessage {
	var out bytes.Buffer
	out.WriteByte('[')
	for i := 0; out.Len() < size; i++ {
		if i > 0 {
			out.WriteByte(',')
		}
		fmt.Fprintf(&out, `{"id":%d,"name":"item-%d","tags":["alpha","beta"],"score":%d.5,"ok":true}`, i, i, i%97)
	}
	out.WriteByte(']')
	return out.Bytes()
}

// BenchmarkMoveRunsLargeResult completes runs whose results are large. The batch statement
// carries each result inside the JSON array of its moves, so a large result is read once by the
// client and twice by the server; the sizes show where that stops being cheap. Setup is outside
// the measurement.
func BenchmarkMoveRunsLargeResult(b *testing.B) {
	ctx := context.Background()
	q := store.New(testDB.Pool)

	for _, tc := range []struct {
		name  string
		size  int
		moves int
	}{
		{"1MB", 1 << 20, 1},
		{"4MB", 4 << 20, 1},
		{"16MB", 16 << 20, 1},
		{"4x1MB", 1 << 20, 4},
	} {
		b.Run(tc.name, func(b *testing.B) {
			require.NoError(b, testDB.CleanTables(ctx))
			job := baseJob(newID(), testutil.ID("project-result-bench"))
			require.NoError(b, q.CreateJob(ctx, job))
			result := largeResult(tc.size)
			b.SetBytes(int64(len(result) * tc.moves))
			b.ReportAllocs()

			for b.Loop() {
				b.StopTimer()
				moves := make([]store.RunMove, tc.moves)
				for i := range moves {
					run := baseRun(job, newID())
					run.Status = domain.RunStateRunning
					require.NoError(b, q.CreateRun(ctx, run))
					moves[i] = store.RunMove{
						RunID: run.ID, From: domain.RunStateRunning, To: domain.RunStateCompleted,
						Fields: store.RunFields{Result: store.WriteValue(result), FinishedAt: store.WriteTime(time.Now())},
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
