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

// TestRunsScheduledSurviveEngineRestart kills every engine process while runs
// are scheduled. One falls due while nothing runs, the other after the restart:
// the timer is the row, so both wake once.
func TestRunsScheduledSurviveEngineRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	s := Start(t, Config{})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "scheduled-across-restart"})
	require.NoError(t, err)

	const whileDown, afterRestart = "due-while-down", "due-after-restart"
	now := time.Now()
	scheduled, err := s.ScheduleRuns(ctx, jobID, map[string]time.Time{
		whileDown:    now.Add(10 * time.Second),
		afterRestart: now.Add(45 * time.Second),
	})
	require.NoError(t, err)
	// KillAll would start every process again at once; this test stays down until the first
	// timer is overdue.
	for _, p := range s.Processes() {
		require.NoError(t, p.Kill())
	}

	atKill, err := s.TimerWakes(ctx)
	require.NoError(t, err)
	require.Len(t, atKill, 2)
	for _, wake := range atKill {
		require.Zero(t, wake.Wakes, "%s woke before the kill", wake.Key)
	}

	// Stay down until the first timer is overdue.
	require.NoError(t, sleepCtx(ctx, time.Until(now.Add(15*time.Second))))
	for _, p := range s.Processes() {
		require.NoError(t, p.Start(ctx))
	}
	restarted := time.Now()

	accepted := make(map[string]string, len(scheduled))
	for _, runID := range scheduled {
		accepted[runID] = runID
	}
	report, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	wakes, err := s.TimerWakes(ctx)
	require.NoError(t, err)

	t.Run("RUNS-054 a scheduled run wakes once at its due time after every process was killed", func(t *testing.T) {
		assert.Equal(t, 2, report.ByStatus[domain.RunStateCompleted], report.String())
		require.Len(t, wakes, 2)
		for _, wake := range wakes {
			assert.Equal(t, 1, wake.Wakes, "wakes of %s", wake.Key)
			assert.Equal(t, 1, wake.ReadyEvents, "ready events of %s", wake.Key)
			assert.Len(t, s.Endpoint.CallsFor(wake.RunID), 1, "calls of %s", wake.Key)
			assert.False(t, wake.WokeAt.Before(wake.DueAt), "%s woke %s early", wake.Key, -wake.Late())
			if wake.Key == afterRestart {
				assert.Less(t, wake.Late(), timerWakeBound, "%s woke late", wake.Key)
			}
		}
		assert.Less(t, restarted.Sub(now), 45*time.Second, "the second timer must fall due after the restart")
	})
}
