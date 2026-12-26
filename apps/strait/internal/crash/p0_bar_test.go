//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
)

// defaultPullRequestKills is the kill count when STRAIT_CRASH_KILLS is unset:
// the pull request count of DUR-Q4. The long check by hand sets 1,000.
const defaultPullRequestKills = 100

// mixWorkerSpec arms every kill point in the engine processes of the kill mixes
// at 1 %, and the two retry points at 10 %: only the one call in ten that
// fails reaches them. Which points the random kills hit is chance; that each
// one fires is proven by sweepKillPoints.
const mixWorkerSpec = "*=0.01," +
	string(crashpoint.WorkerBeforeRetrySchedule) + "=0.1," +
	string(crashpoint.WorkerAfterRetrySchedule) + "=0.1"

// mixAPISpec arms the kill point of the trigger transaction in the API process
// of the kill mixes. APIAfterIdempotencyCommit is armed only in
// TestJobTriggerResponseLost, which owns the row about a trigger whose
// response is lost; no mix claims it. APIBeforeIdempotencyComplete is on the
// path without a request transaction, which no trigger takes.
const mixAPISpec = string(crashpoint.QueueBeforeEnqueueCommit) + "=0.01"

// TestP0BarJobKills runs the P0 pass bar for job runs: hard kills of the API
// and engine processes, once at every kill point of the run path and then at
// kill points and random times, under a steady trigger load. The endpoint honors the key and fails one call
// in ten, so the retry path is in the mix.
func TestP0BarJobKills(t *testing.T) {
	kills := KillsFromEnv(t, defaultPullRequestKills)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(time.Duration(kills)*time.Second+15*time.Minute))
	defer cancel()

	workerArmed := map[string]string{crashpoint.EnvVar: mixWorkerSpec}
	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI, Env: map[string]string{crashpoint.EnvVar: mixAPISpec}},
			{Name: "engine-1", Mode: ModeEngine, Env: workerArmed},
			{Name: "engine-2", Mode: ModeEngine, Env: workerArmed},
		},
		Endpoint: EndpointConfig{Dedupe: true, FailRate: 0.1, MaxLatency: 50 * time.Millisecond},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "p0-bar"})
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
	swept := sweepKillPoints(ctx, t, s)
	stats, killErr := RunKills(ctx, KillPlan{Kills: kills, Targets: s.Processes()})
	accepted, failed := load.Stop()
	require.NoError(t, killErr, stats.String())
	maps.Copy(accepted, swept)

	// DUR-001 and DUR-004 ask for a terminal state. A run that no process could
	// start before its start deadline expires, which is finished, not lost: the
	// jobs here set no TTL, so the deadline is the job timeout plus a minute, and
	// a run parked behind a closed endpoint gate can wait longer than that,
	// because the kill loop rarely leaves a process up long enough to release it.
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound, AllowAnyTerminal())
	require.NoError(t, err)
	var backends int
	require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()`).Scan(&backends))
	t.Logf("kill loop: %s", stats)
	t.Logf("runs: %s", rep)
	t.Logf("postgres backends on the stack database after recovery: %d", backends)

	t.Run("the kill loop saw only the kills it caused", func(t *testing.T) {
		assert.Equal(t, kills, stats.Total, stats.String())
		assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
		assert.Positive(t, stats.Crashpoint, "no kill point fired: %s", stats)
		assert.Positive(t, stats.Harness, "no random kill happened: %s", stats)
	})

	// A trigger that never got a run ID is not a created run, so DUR-001 does
	// not count it; a row it did create is still checked below. Retrying such
	// a key after the API died mid-request is DUR-079, logged here as a
	// finding.
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d trigger keys never got a run ID: %v", len(failed), failed)
	}

	t.Run("DUR-001 hard kills at random points lose no run", func(t *testing.T) {
		require.Positive(t, rep.Accepted, "the load triggered no run")
		assert.Empty(t, rep.Missing, "accepted runs with no row")
		assert.Equal(t, rep.Created, rep.Finished, rep.String())
		assert.Empty(t, rep.DuplicateTriggers, "trigger keys with more than one run")
		assert.Empty(t, rep.CompletedWithoutEffect, "completed runs with no effect at the endpoint")
		assert.Empty(t, rep.RepeatedEffects, "keys with more than one effect")
		assert.Empty(t, rep.UnknownEffects, "effects for keys that match no run")
	})

	t.Run("DUR-004 every run finishes after hard kills", func(t *testing.T) {
		assert.Empty(t, rep.NotFinished, rep.String())
		assert.Less(t, rep.RecoveryTime, recoveryBound, rep.String())
		assert.Empty(t, rep.Problems())
	})
}
