//go:build crash

package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestAllEngineProcessesKilled kills every strait process at once, several
// times, while runs are queued and in flight, and checks that each unfinished
// run resumes after the restart.
func TestAllEngineProcessesKilled(t *testing.T) {
	const rounds = 3
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	s := Start(t, Config{
		// The endpoint is slow so a backlog builds and calls are in flight
		// when every process dies.
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 400 * time.Millisecond},
		Env:      map[string]string{"WORKER_CONCURRENCY": "4"},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "all-killed"})
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 40})
	unfinishedAtKill := make([]int, 0, rounds)
	for range rounds {
		time.Sleep(2 * time.Second)
		runs, err := s.Runs(ctx)
		require.NoError(t, err)
		open := 0
		for _, r := range runs {
			if !r.Status.IsTerminal() {
				open++
			}
		}
		unfinishedAtKill = append(unfinishedAtKill, open)
		require.NoError(t, KillAll(ctx, s.Processes()))
	}
	accepted, failed := load.Stop()
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d trigger keys never got a run ID: %v", len(failed), failed)
	}

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("unfinished runs at each kill: %v", unfinishedAtKill)
	t.Logf("runs: %s", rep)

	t.Run("DUR-052 every unfinished run resumes after all engine processes are killed", func(t *testing.T) {
		for i, n := range unfinishedAtKill {
			require.Positive(t, n, "round %d killed the processes with no unfinished run", i+1)
		}
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Equal(t, rep.Created, rep.Finished, rep.String())
	})
}
