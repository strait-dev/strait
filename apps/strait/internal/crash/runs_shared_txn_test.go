//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestJobRunsAndReadyEventsUnderRandomKills kills the API at random times
// while it takes a steady trigger load. No worker runs during the kills, so
// nothing consumes a ready event, or sends a missing one again, before every
// run is checked.
func TestJobRunsAndReadyEventsUnderRandomKills(t *testing.T) {
	kills := KillsFromEnv(t, 30)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(time.Duration(kills)*5*time.Second+10*time.Minute))
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	// No worker runs during the kills, so a run waits for as long as the kill loop
	// takes; a start deadline of the default length would expire the early ones.
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "shared-txn"},
		JobOptions{Fields: map[string]any{"run_ttl_secs": 3600}})
	require.NoError(t, err)
	api := s.Process("api")
	workers := []*Process{s.Process("worker-1"), s.Process("worker-2")}
	for _, w := range workers {
		require.NoError(t, w.Kill())
	}

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, KeyPrefix: "shared-txn"})
	stats, err := RunKills(ctx, KillPlan{Kills: kills, Targets: []*Process{api}, MinGap: 200 * time.Millisecond, MaxGap: 2 * time.Second})
	require.NoError(t, err)
	accepted, failed := load.Stop()

	runs, orphans, err := runsReadyEvents(ctx, s)
	require.NoError(t, err)
	t.Logf("%s; runs: %d, accepted: %d, triggers that gave up: %d", stats, len(runs), len(accepted), len(failed))

	for _, w := range workers {
		require.NoError(t, w.Start(ctx))
	}

	t.Run("RUNS-267 random kills of the API never split a run from its ready event", func(t *testing.T) {
		require.NotEmpty(t, accepted, "the load created no run, so the kills proved nothing")
		assert.Zero(t, stats.Unexpected, stats.String())
		assert.Zero(t, orphans, "ready events without a run")
		var split []runsReadyState
		for _, run := range runs {
			if run.State != string(domain.RunStateQueued) || run.Markers != 1 || run.Events != 1 {
				split = append(split, run)
			}
		}
		assert.Empty(t, split, "runs not queued with exactly one ready event")

		rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
		require.NoError(t, err)
		assert.Empty(t, rep.Problems(), rep.String())
	})
}
