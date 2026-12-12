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

// retryTimer is what the database holds for a run that waits for a retry.
type retryTimer struct {
	State        string
	Attempt      int
	DueAt        time.Time
	DueInSecs    float64
	OpenAttempts int
	Slots        int
}

func readRetryTimer(ctx context.Context, t *testing.T, s *Stack, runID string) retryTimer {
	t.Helper()
	var out retryTimer
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT r.state, r.attempt, r.next_retry_at, extract(epoch FROM r.next_retry_at - now())::float8,
		       (SELECT count(*) FROM run_attempts a WHERE a.run_id = r.id AND a.outcome IS NULL),
		       (SELECT count(*) FROM run_slots sl WHERE sl.run_id = r.id)
		FROM runs r WHERE r.id = $1 AND r.next_retry_at IS NOT NULL`, runID).
		Scan(&out.State, &out.Attempt, &out.DueAt, &out.DueInSecs, &out.OpenAttempts, &out.Slots))
	return out
}

// TestRunsLongRetryDelay restarts every process while a run waits out a long
// retry delay. The delay is a column, so a test that cannot wait days moves
// the stored due time instead of the clock.
func TestRunsLongRetryDelay(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s := Start(t, Config{})

	cases := []struct {
		name  string
		key   string
		delay time.Duration
	}{
		{name: "DUR-086 a one hour retry delay is a timer in Postgres and fires once", key: "retry-hour", delay: time.Hour},
		{name: "RUNS-109 a retry delay of days holds no worker, survives restarts, and wakes once", key: "retry-days", delay: 72 * time.Hour},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ep := s.NewEndpoint(EndpointConfig{Dedupe: true, FailAttempts: 1})
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: tc.key}, JobOptions{
				EndpointURL: ep.URL(),
				Fields: map[string]any{"retry_policy": map[string]any{
					"backoff": "custom", "delays_secs": []int{int(tc.delay.Seconds())}, "jitter_pct": 0,
				}},
			})
			require.NoError(t, err)
			runID, err := s.TriggerRun(ctx, jobID, tc.key)
			require.NoError(t, err)
			require.Eventually(t, func() bool {
				var waiting bool
				err := s.DB.QueryRow(ctx, `SELECT next_retry_at IS NOT NULL FROM runs WHERE id = $1`, runID).Scan(&waiting)
				return err == nil && waiting
			}, time.Minute, 100*time.Millisecond, "the run never got a retry time")

			scheduled := readRetryTimer(ctx, t, s, runID)
			assert.Equal(t, string(domain.RunStateQueued), scheduled.State)
			assert.InDelta(t, tc.delay.Seconds(), scheduled.DueInSecs, 120)
			assert.Zero(t, scheduled.OpenAttempts, "an attempt is still open while the run waits")
			assert.Zero(t, scheduled.Slots, "the waiting run holds a slot")

			require.NoError(t, KillAll(ctx, s.Processes()))
			ensureRunning(ctx, t, s.Processes()...)
			// Several poller and reaper cycles must not move the timer.
			require.NoError(t, sleepCtx(ctx, 5*time.Second))
			after := readRetryTimer(ctx, t, s, runID)
			assert.True(t, scheduled.DueAt.Equal(after.DueAt), "the restart moved the due time from %s to %s", scheduled.DueAt, after.DueAt)
			assert.Len(t, ep.CallsFor(runID), 1, "the retry ran early")

			require.NoError(t, KillAll(ctx, s.Processes()))
			_, err = s.DB.Exec(ctx, `UPDATE runs SET next_retry_at = now() + interval '2 seconds' WHERE id = $1`, runID)
			require.NoError(t, err)
			ensureRunning(ctx, t, s.Processes()...)
			status, err := s.WaitRunStatus(ctx, runID, isTerminal)
			require.NoError(t, err)
			assert.Equal(t, domain.RunStateCompleted, status)
			require.NoError(t, sleepCtx(ctx, 5*time.Second))
			assert.Len(t, ep.CallsFor(runID), 2, "the retry must run exactly once")
		})
	}
}
