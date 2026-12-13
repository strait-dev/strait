//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
)

// engineProcesses are three engines in all mode: each serves the API and runs a
// worker, as the shipped binary does by default.
func engineProcesses() []ProcessSpec {
	return []ProcessSpec{
		{Name: "engine-1", Mode: ModeAll},
		{Name: "engine-2", Mode: ModeAll},
		{Name: "engine-3", Mode: ModeAll},
	}
}

// TestRunsEngineKilledAtRandomPoints kills whole engines, each one the API and
// the worker of a run at once, at every kill point on the run path and at random
// times, under a steady trigger load. Triggers go to the first engine that
// serves the API, so the first engine also holds the trigger transaction's kill
// point.
func TestRunsEngineKilledAtRandomPoints(t *testing.T) {
	kills := KillsFromEnv(t, defaultPullRequestKills)
	seed := SeedFromEnv(t, defaultCrashSeed)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(time.Duration(kills)*5*time.Second+15*time.Minute))
	defer cancel()

	s := Start(t, Config{
		Processes: engineProcesses(),
		Endpoint:  EndpointConfig{Dedupe: true, FailRate: 0.1, MaxLatency: 50 * time.Millisecond},
	})
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "engine-kill"}, barStartWindow())
	require.NoError(t, err)

	points := map[string][]crashpoint.Point{
		"engine-1": append([]crashpoint.Point{crashpoint.QueueBeforeEnqueueCommit}, scheduledWorkerPoints...),
		"engine-2": scheduledWorkerPoints,
		"engine-3": scheduledWorkerPoints,
	}
	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
	stats, killErr := RunScheduledKills(ctx, ScheduledKillPlan{Kills: kills, Targets: s.Processes(), Points: points, Seed: seed})
	accepted, failed := load.Stop()
	require.NoError(t, killErr, "seed %d: %s", seed, stats)

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound, AllowAnyTerminal())
	require.NoError(t, err)
	t.Logf("seed %d kill loop: %s", seed, stats)
	t.Logf("runs: %s", rep)
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d trigger keys never got a run ID: %v", len(failed), failed)
	}

	t.Run("RUNS-272 the kill loop saw only the kills it caused", func(t *testing.T) {
		assert.Equal(t, kills, stats.Total, stats.String())
		assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
		want := scheduledSelfKills(s, points, stats.Crashpoint)
		require.NotEmpty(t, want)
		for point, n := range want {
			assert.GreaterOrEqual(t, stats.ByPoint[point], n, "kill point %s: %s", point, stats)
		}
	})

	t.Run("RUNS-272 no run is lost", func(t *testing.T) {
		require.Positive(t, rep.Accepted, "the load triggered no run")
		assert.Empty(t, rep.Missing, "accepted runs with no row")
		assert.Empty(t, rep.DuplicateTriggers, "trigger keys with more than one run")
		assert.Empty(t, rep.CompletedWithoutEffect, "completed runs with no effect at the endpoint")
	})

	t.Run("RUNS-272 no attempt is repeated while the endpoint honors the key", func(t *testing.T) {
		assert.Empty(t, rep.RepeatedEffects, "keys with more than one effect")
		rows, err := s.DB.Query(ctx, `
			SELECT a.run_id::text, count(*) FROM run_attempts a
			JOIN runs r ON r.id = a.run_id
			WHERE r.project_id = $1 AND a.outcome = 'succeeded'
			GROUP BY a.run_id HAVING count(*) > 1`, s.ProjectID())
		require.NoError(t, err)
		defer rows.Close()
		repeated := map[string]int{}
		for rows.Next() {
			var runID string
			var n int
			require.NoError(t, rows.Scan(&runID, &n))
			repeated[runID] = n
		}
		require.NoError(t, rows.Err())
		assert.Empty(t, repeated, "runs with more than one attempt saved as succeeded")
	})

	t.Run("RUNS-272 every run finishes as D18 counts it", func(t *testing.T) {
		assert.Empty(t, rep.NotFinished, rep.String())
		assert.Less(t, rep.RecoveryTime, recoveryBound, rep.String())
		unfinished, err := unfinishedByD18(ctx, s)
		require.NoError(t, err)
		assert.Empty(t, unfinished)
	})
}
