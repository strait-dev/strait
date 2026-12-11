//go:build crash

//nolint:paralleltest,tparallel // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
)

func TestKillSchedule(t *testing.T) {
	t.Parallel()

	workerPoints := []crashpoint.Point{
		crashpoint.WorkerAfterClaim,
		crashpoint.WorkerBeforeDispatch,
		crashpoint.WorkerAfterDispatch,
		crashpoint.WorkerBeforeComplete,
		crashpoint.WorkerAfterComplete,
	}
	points := map[string][]crashpoint.Point{
		"api":      {crashpoint.QueueBeforeEnqueueCommit},
		"worker-1": workerPoints,
		"worker-2": workerPoints,
	}
	order := []string{"api", "worker-1", "worker-2"}

	count := func(schedule []pointKill) map[crashpoint.Point]int {
		out := map[crashpoint.Point]int{}
		for _, k := range schedule {
			out[k.Point]++
		}
		return out
	}

	t.Run("DUR-001 the schedule names every armed point once per block", func(t *testing.T) {
		// One cycle: 3 kills at the API, then 5 at each worker.
		schedule := killSchedule(order, points, 0, 13)
		require.Len(t, schedule, 13)
		got := count(schedule)
		assert.Equal(t, 3, got[crashpoint.QueueBeforeEnqueueCommit])
		for _, p := range workerPoints {
			assert.Equal(t, 2, got[p], "%s", p)
		}
	})

	t.Run("DUR-001 a long schedule reaches every point within one of the others", func(t *testing.T) {
		const kills = 1000
		got := count(killSchedule(order, points, 0, kills))
		require.Len(t, got, 6)
		for _, p := range workerPoints {
			assert.InDelta(t, got[workerPoints[0]], got[p], 2, "%s", p)
		}
		assert.Positive(t, got[crashpoint.QueueBeforeEnqueueCommit])
	})

	t.Run("DUR-001 a block keeps its target until it ends", func(t *testing.T) {
		schedule := killSchedule(order, points, 0, 14)
		var targets []string
		for _, k := range schedule {
			if len(targets) == 0 || targets[len(targets)-1] != k.Target {
				targets = append(targets, k.Target)
			}
		}
		assert.Equal(t, []string{"api", "worker-1", "worker-2", "api"}, targets)
	})

	t.Run("DUR-001 the same inputs give the same schedule", func(t *testing.T) {
		first := killSchedule(order, points, 0, 200)
		second := killSchedule(order, points, 0, 200)
		assert.Equal(t, first, second)
	})

	t.Run("DUR-001 a target with no points is left out and no points is no schedule", func(t *testing.T) {
		assert.Nil(t, killSchedule(order, nil, 0, 10))
		only := killSchedule(order, map[string][]crashpoint.Point{"worker-1": workerPoints}, 0, 10)
		for _, k := range only {
			assert.Equal(t, "worker-1", k.Target)
		}
	})
}

func TestSeedFromEnv(t *testing.T) {
	t.Run("DUR-001 an unset seed is the default and a set one is read", func(t *testing.T) {
		t.Setenv(SeedEnv, "")
		assert.Equal(t, uint64(7), SeedFromEnv(t, 7))
		t.Setenv(SeedEnv, "42")
		assert.Equal(t, uint64(42), SeedFromEnv(t, 7))
	})
}
