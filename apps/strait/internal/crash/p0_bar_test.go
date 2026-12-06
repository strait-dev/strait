//go:build crash

package crash

import (
	"context"
	"testing"
	"time"

	"strait/internal/crashpoint"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// defaultPullRequestKills is the kill count when STRAIT_CRASH_KILLS is unset:
// the pull request count of DUR-Q4. The nightly run sets 1,000.
const defaultPullRequestKills = 100

// mixWorkerSpec arms every kill point in the worker processes of the kill mixes
// at 1 %, and the two retry points at 10 %: only the one call in ten that
// fails reaches them, so at 1 % they would rarely fire in a run of a hundred
// kills.
const mixWorkerSpec = "*=0.01," +
	string(crashpoint.WorkerBeforeRetrySchedule) + "=0.1," +
	string(crashpoint.WorkerAfterRetrySchedule) + "=0.1"

// mixAPISpec arms the kill point of the trigger transaction in the API process
// of the kill mixes. APIBeforeIdempotencyComplete is armed only in
// TestJobTriggerResponseLost: a kill there leaves its idempotency key pending
// for 24 h (strait-v2-plan#19), so a load that armed it would wait out the
// trigger timeout on every such key.
const mixAPISpec = string(crashpoint.QueueBeforeReadyEvent) + "=0.01"

// mixPoints are the kill points the kill mixes arm and every run reaches, so a
// run of defaultPullRequestKills kills expects each to fire. The retry points
// and QueueBeforeEnqueueExisting (a worker disconnect requeue, armed by
// TestJobRunWithoutReadyEvent) are armed or left to their own tests but not
// required here.
var mixPoints = []crashpoint.Point{
	crashpoint.WorkerAfterClaim,
	crashpoint.WorkerBeforeDispatch,
	crashpoint.WorkerAfterDispatch,
	crashpoint.WorkerBeforeComplete,
	crashpoint.WorkerAfterComplete,
	crashpoint.QueueBeforeReadyEvent,
}

// assertSelfKills asserts the kill loop's self-kills include every named
// point, so a row that claims to kill at a point proves the point fired, not
// only that some point did. Fewer kills than the pull request count are too
// few to expect every point to fire, and are only logged.
func assertSelfKills(t *testing.T, stats KillStats, kills int, points ...crashpoint.Point) {
	t.Helper()
	if kills < defaultPullRequestKills {
		t.Logf("%d kills are too few to expect every kill point to fire; self-kills per point: %v", kills, stats.ByPoint)
		return
	}
	for _, point := range points {
		assert.Positive(t, stats.ByPoint[point], "kill point %s never fired: %s", point, stats)
	}
}

// recoveryBound is how long every run may take to finish after the last
// kill. It covers the stale threshold, the reaper interval, and the stale
// retry backoff of a run that lost several attempts in a row.
const recoveryBound = 3 * time.Minute

// TestP0BarJobKills runs the P0 pass bar for job runs: hard kills of the API
// and worker processes, at kill points on the run path and at random times,
// under a steady trigger load. The endpoint honors the key and fails one call
// in ten, so the retry path is in the mix.
func TestP0BarJobKills(t *testing.T) {
	kills := KillsFromEnv(t, defaultPullRequestKills)
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(kills)*time.Second+15*time.Minute)
	defer cancel()

	workerArmed := map[string]string{crashpoint.EnvVar: mixWorkerSpec}
	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI, Env: map[string]string{crashpoint.EnvVar: mixAPISpec}},
			{Name: "worker-1", Mode: ModeWorker, Env: workerArmed},
			{Name: "worker-2", Mode: ModeWorker, Env: workerArmed},
		},
		Endpoint: EndpointConfig{Dedupe: true, FailRate: 0.1, MaxLatency: 50 * time.Millisecond},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "p0-bar"})
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
	stats, killErr := RunKills(ctx, KillPlan{Kills: kills, Targets: s.Processes()})
	accepted, failed := load.Stop()
	require.NoError(t, killErr, stats.String())

	// DUR-001 and DUR-004 ask for a terminal state: a run that loses its whole
	// attempt budget to kills expires, which is finished, not lost.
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
		assertSelfKills(t, stats, kills, mixPoints...)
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
