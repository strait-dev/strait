package worker

import (
	"context"
	"log/slog"
	"strconv"
	"testing"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// BenchmarkDequeueRunsIdle is a poll that finds nothing to run. Every idle poll
// of every executor pays for it, so it must not size a run slice by capacity.
func BenchmarkDequeueRunsIdle(b *testing.B) {
	for _, capacity := range []int{8, 25, 50} {
		b.Run("capacity="+strconv.Itoa(capacity), func(b *testing.B) {
			exec := &Executor{queue: &mockStrategyQueue{}, logger: slog.Default()}
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				runs, _, err := exec.dequeueRuns(ctx, capacity)
				if err != nil || len(runs) != 0 {
					b.Fatalf("idle poll returned %d runs, err %v", len(runs), err)
				}
			}
		})
	}
}

// TestDequeueRunsIdlePollAllocatesNoRunSlice is the regression contract for
// BenchmarkDequeueRunsIdle: the claim batch grows with what was claimed, never
// with the poll's capacity.
//
//nolint:paralleltest // counts allocations, which other tests would add to
func TestDequeueRunsIdlePollAllocatesNoRunSlice(t *testing.T) {
	exec := &Executor{queue: &mockStrategyQueue{}, logger: slog.Default()}
	ctx := context.Background()
	allocs := testing.AllocsPerRun(100, func() {
		_, _, _ = exec.dequeueRuns(ctx, 50)
	})
	require.Zero(t, allocs, "an idle poll allocates nothing")
}

// TestDequeueRunsReturnsEveryClaimedRun keeps the lazy batch from dropping or
// reordering runs when several passes append to it.
func TestDequeueRunsReturnsEveryClaimedRun(t *testing.T) {
	t.Parallel()
	q := &mockStrategyQueue{
		dequeueNRuns: []domain.JobRun{{ID: "http-1"}, {ID: "http-2"}},
		workerRuns:   []domain.JobRun{{ID: "worker-1"}},
	}
	exec := &Executor{
		queue:  q,
		logger: slog.Default(),
		queueSnapshotter: staticStrategySnapshotter{
			queues: []domain.WorkerQueueRef{{ProjectID: "proj-1", QueueName: "default"}},
		},
	}
	runs, requested, err := exec.dequeueRuns(context.Background(), 5)
	require.NoError(t, err)
	require.Equal(t, 5, requested)
	require.Len(t, runs, 3)
	require.Equal(t, []string{"http-1", "http-2", "worker-1"}, []string{runs[0].ID, runs[1].ID, runs[2].ID})
}
