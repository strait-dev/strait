//go:build integration

package events_test

import (
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The writes below are the ones that finish a run in the engine. Only the relay
// puts a finished run in the rollup health is read from.
func TestRelayJobStatsOnPostgres(t *testing.T) {
	f := newOutboxFixture(t)
	finish := func(t *testing.T, to domain.RunStateName, took time.Duration, fields map[string]any) {
		t.Helper()
		run := testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)
		started := time.Now().Add(-took)
		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, domain.RunStateQueued, domain.RunStateRunning,
			map[string]any{"started_at": started}))
		if fields == nil {
			fields = map[string]any{}
		}
		fields["finished_at"] = started.Add(took)
		require.NoError(t, f.queries.UpdateRunStatus(f.ctx, run.ID, domain.RunStateRunning, to, fields))
	}
	finish(t, domain.RunStateCompleted, 10*time.Second, nil)
	finish(t, domain.RunStateDeadLetter, 20*time.Second, map[string]any{"failure_reason": domain.FailureReasonCrash})
	testutil.MustCreateRun(t, f.ctx, f.queries, f.job, nil)

	relay, _ := f.relay(t)
	require.NoError(t, relay.Drain(f.ctx))
	require.NoError(t, relay.Drain(f.ctx))

	t.Run("INS-052 each finished run is counted once with its outcome and duration", func(t *testing.T) {
		stats, err := f.queries.GetJobHealthStats(f.ctx, f.job.ID, time.Now().Add(-24*time.Hour))
		require.NoError(t, err)
		assert.Equal(t, 2, stats.TotalRuns)
		assert.Equal(t, 1, stats.CompletedRuns)
		assert.Equal(t, 1, stats.CrashedRuns)
		assert.InDelta(t, 15, stats.AvgDurationSecs, 0.001)
		assert.InDelta(t, 19.5, stats.P95DurationSecs, 0.001)
	})
}
