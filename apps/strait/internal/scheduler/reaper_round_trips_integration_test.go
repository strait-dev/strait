//go:build integration

package scheduler

import (
	"context"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
	"strait/internal/worker"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A reaper pass holds an advisory lock, so what it costs must not grow with the
// number of runs it finds.
func TestReaperPassRoundTrips(t *testing.T) {
	ctx := context.Background()
	tdb := schedulerIntegrationDB(t, ctx)
	counter := &testutil.RoundTrips{}
	pool, err := tdb.TracedPool(ctx, counter)
	require.NoError(t, err)
	t.Cleanup(pool.Close)
	traced := store.New(pool)
	limit := func(policy worker.DLQOverflowPolicy, perJob int) *worker.DLQCapEnforcer {
		return worker.NewDLQCapEnforcer(traced, worker.DLQCapConfig{MaxPerJob: perJob, MaxPerProject: 10000, Policy: policy}, nil)
	}

	states := func(t *testing.T) map[string]int {
		t.Helper()
		rows, err := tdb.Pool.Query(ctx,
			`SELECT state || CASE WHEN visible_until IS NULL THEN '' ELSE ' masked' END, count(*) FROM runs GROUP BY 1`)
		require.NoError(t, err)
		defer rows.Close()
		counts := map[string]int{}
		for rows.Next() {
			var state string
			var n int
			require.NoError(t, rows.Scan(&state, &n))
			counts[state] = n
		}
		require.NoError(t, rows.Err())
		return counts
	}

	// pass seeds count stale runs over two jobs, runs one pass and returns its round trips.
	pass := func(t *testing.T, maxAttempts, count int, deadLetters DeadLetterCap, prepare string, run func(*Reaper)) int64 {
		t.Helper()
		require.NoError(t, tdb.CleanTables(ctx))
		seedStaleRuns(t, ctx, tdb, maxAttempts, 2, count)
		if prepare != "" {
			_, err := tdb.Pool.Exec(ctx, prepare)
			require.NoError(t, err)
		}
		reaper := NewReaper(traced, time.Hour, 5*time.Minute, 0, 0, false, nil).WithDeadLetterCap(deadLetters)
		counter.Reset()
		run(reaper)
		return counter.Count()
	}
	stale := func(r *Reaper) { r.reapStale(ctx) }

	cases := []struct {
		name        string
		maxAttempts int
		cap         DeadLetterCap
		prepare     string
		run         func(*Reaper)
		trips       int64
		want        func(count int) map[string]int
	}{
		{
			name: "RUNS-268 requeues stale runs", maxAttempts: 3, cap: limit(worker.DLQOverflowDropOldest, 1000), run: stale,
			// List, jobs, moves.
			trips: 3,
			want:  func(n int) map[string]int { return map[string]int{string(domain.RunStateQueued): n} },
		},
		{
			name: "RUNS-269 dead-letters stale runs under the cap", maxAttempts: 1, cap: limit(worker.DLQOverflowDropOldest, 1000), run: stale,
			// List, jobs, moves, depths.
			trips: 4,
			want:  func(n int) map[string]int { return map[string]int{string(domain.RunStateDeadLetter): n} },
		},
		{
			name: "RUNS-142 drops the oldest past the cap", maxAttempts: 1, cap: limit(worker.DLQOverflowDropOldest, 2), run: stale,
			// List, jobs, moves, depths, mask.
			trips: 5,
			want: func(n int) map[string]int {
				return map[string]int{"dead_letter": 4, "dead_letter masked": n - 4}
			},
		},
		{
			name: "RUNS-142 turns runs away past the cap", maxAttempts: 1, cap: limit(worker.DLQOverflowReject, 2), run: stale,
			// List, jobs, depths, moves.
			trips: 4,
			want:  func(n int) map[string]int { return map[string]int{"dead_letter": 4, "failed": n - 4} },
		},
		{
			name: "RUNS-058 expires runs", maxAttempts: 1, run: func(r *Reaper) { r.reapExpired(ctx) },
			// Only a run that never started expires.
			prepare: `WITH forgotten AS (DELETE FROM run_attempts)
				UPDATE runs SET state = 'queued', expires_at = now() - interval '1 minute'`,
			// List, moves.
			trips: 2,
			want:  func(n int) map[string]int { return map[string]int{string(domain.RunStateExpired): n} },
		},
		{
			name: "RUNS-127 times out runs", maxAttempts: 1, run: func(r *Reaper) { r.reapRunDeadlines(ctx) },
			prepare: `UPDATE runs SET deadline_at = now() - interval '1 minute'`,
			// List, moves, descendants.
			trips: 3,
			want:  func(n int) map[string]int { return map[string]int{string(domain.RunStateTimedOut): n} },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name+" in a fixed number of round trips", func(t *testing.T) {
			for _, count := range []int{6, 40} {
				assert.Equal(t, tc.trips, pass(t, tc.maxAttempts, count, tc.cap, tc.prepare, tc.run), "%d runs", count)
				assert.Equal(t, tc.want(count), states(t), "%d runs", count)
			}
		})
	}
}
