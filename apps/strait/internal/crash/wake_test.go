//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// wakeSamples is how many runs each latency measurement triggers.
const wakeSamples = 40

// wakeTriggers are the triggers that tell a writer's session it owes a wake.
var wakeTriggers = map[string]string{
	"event_outbox_notify":               "event_outbox",
	"trg_runs_queue_wake_insert_notify": "runs",
	"trg_runs_queue_wake_update_notify": "runs",
}

// wakeLatency is how long a triggered run took to reach the endpoint and the
// dashboard, measured from before the trigger request.
type wakeLatency struct{ claimed, shown []time.Duration }

func (l wakeLatency) String() string {
	return fmt.Sprintf("claim p50 %s p99 %s, dashboard p50 %s p99 %s",
		Percentile(l.claimed, 50).Round(time.Millisecond), Percentile(l.claimed, 99).Round(time.Millisecond),
		Percentile(l.shown, 50).Round(time.Millisecond), Percentile(l.shown, 99).Round(time.Millisecond))
}

// measureWake triggers runs one at a time, a tenth of a second apart, so each
// finds the workers idle.
func measureWake(ctx context.Context, t *testing.T, s *Stack, feed *RelayFeed, jobID, prefix string) wakeLatency {
	t.Helper()
	started := make(map[string]time.Time, wakeSamples)
	for i := range wakeSamples {
		at := time.Now()
		runID, err := s.TriggerRun(ctx, jobID, fmt.Sprintf("%s-%d", prefix, i))
		require.NoError(t, err)
		started[runID] = at
		require.NoError(t, sleepCtx(ctx, 100*time.Millisecond))
	}

	var out wakeLatency
	for runID, at := range started {
		status, err := s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		require.Equal(t, domain.RunStateCompleted, status)
		calls := s.Endpoint.CallsFor(runID)
		require.NotEmpty(t, calls)
		out.claimed = append(out.claimed, calls[0].At.Sub(at))
		out.shown = append(out.shown, shownAt(ctx, t, s, feed, runID).Sub(at))
	}
	return out
}

// shownAt waits for the first live update of a run and returns when it arrived.
func shownAt(ctx context.Context, t *testing.T, s *Stack, feed *RelayFeed, runID string) time.Time {
	t.Helper()
	rows, err := s.DB.Query(ctx,
		`SELECT id::text FROM event_outbox WHERE aggregate_type = 'run' AND aggregate_id = $1 ORDER BY seq`, runID)
	require.NoError(t, err)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	require.NotEmpty(t, ids)

	var first time.Time
	require.Eventually(t, func() bool {
		arrived := feed.FirstArrivals()
		for _, id := range ids {
			if at, ok := arrived[id]; ok && (first.IsZero() || at.Before(first)) {
				first = at
			}
		}
		return !first.IsZero()
	}, 30*time.Second, 10*time.Millisecond, "no live update for run %s", runID)
	return first
}

// TestWakeLatency proves that a write sent through the binary wakes the
// executors and reaches the dashboard, and that both still happen when no wake
// is ever sent, as after a node dies between its commit and its notification.
func TestWakeLatency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	// A poll this long leaves the wake as the only way to claim a run promptly.
	// The config wants each of these timings above the one before it.
	slowPoll := map[string]string{
		"POLLER_INTERVAL":         "20s",
		"HEARTBEAT_INTERVAL":      "25s",
		"WORKER_DB_SYNC_INTERVAL": "30s",
		"STALE_THRESHOLD":         "80s",
	}
	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI},
			{Name: "worker-1", Mode: ModeWorker, Env: slowPoll},
		},
		Endpoint: EndpointConfig{Dedupe: true},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "wake-latency"})
	require.NoError(t, err)
	feed, err := s.WatchRuns(ctx, s.ProjectID())
	require.NoError(t, err)
	// The first run of a queue also sets the queue up.
	warmUp, err := s.TriggerRun(ctx, jobID, "warm-up")
	require.NoError(t, err)
	_, err = s.WaitRunStatus(ctx, warmUp, isTerminal)
	require.NoError(t, err)

	t.Run("DUR-066 EVT-016 a triggered run is claimed at once and reaches the dashboard within a second", func(t *testing.T) {
		got := measureWake(ctx, t, s, feed, jobID, "woken")

		t.Log(got)
		assert.Less(t, Percentile(got.claimed, 99), time.Second)
		assert.Less(t, Percentile(got.shown, 99), relayDashboardBound)
	})

	t.Run("DUR-065 a run whose wake is never sent is claimed by the poll and still reaches the dashboard", func(t *testing.T) {
		worker := s.Process("worker-1")
		worker.SetEnv("POLLER_INTERVAL", "1s")
		require.NoError(t, worker.Restart(ctx))
		for trigger, table := range wakeTriggers {
			_, err := s.DB.Exec(ctx, "ALTER TABLE "+table+" DISABLE TRIGGER "+trigger)
			require.NoError(t, err)
			t.Cleanup(func() {
				_, err := s.DB.Exec(context.WithoutCancel(ctx), "ALTER TABLE "+table+" ENABLE TRIGGER "+trigger)
				assert.NoError(t, err)
			})
		}

		got := measureWake(ctx, t, s, feed, jobID, "unwoken")

		t.Log(got)
		// One poll, and room for a slow machine.
		assert.Less(t, Percentile(got.claimed, 99), 3*time.Second)
		assert.Less(t, Percentile(got.shown, 99), relayDashboardBound)
	})
}
