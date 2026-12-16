//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// workflowWakeBound is how late a sleep may wake after the engines that hold its timer are gone: the reaper's
// pass and one poll on the short lease, the stale scan on the shipped one.
var workflowWakeBound = func() time.Duration {
	if productionLease() {
		return 2 * time.Minute
	}
	return 15 * time.Second
}()

// sleepWait is the wait of a run's sleep: when it was due, when it closed, and its state.
type sleepWait struct {
	id     string
	due    time.Time
	closed *time.Time
	state  string
}

func readSleepWait(t *testing.T, ctx context.Context, s *Stack, runID string) sleepWait {
	t.Helper()
	var w sleepWait
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT id::text, due_at, closed_at, state FROM workflow_run_waits WHERE run_id = $1::uuid AND kind = 'sleep'`,
		runID).Scan(&w.id, &w.due, &w.closed, &w.state))
	return w
}

// wakes counts the moves of a run from waiting to queued, from the move log of WatchWorkflows.
func wakes(t *testing.T, ctx context.Context, s *Stack, runID string) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT state, lag(state) OVER (ORDER BY seq) AS before
			FROM tracelog.workflow_moves WHERE run_id = $1 AND step IS NULL) m
		WHERE m.before = 'waiting' AND m.state = 'queued'`, runID).Scan(&n))
	return n
}

// TestWorkflowSleepCrash kills the engines while a run sleeps, and checks that the sleep wakes it once, from its
// timer in Postgres, at most workflowWakeBound after the engines can run it.
func TestWorkflowSleepCrash(t *testing.T) {
	short := 45 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute+short))
	defer cancel()
	shapes := map[string]WorkflowShape{"nap": workflowSleep, "short": workflowSleep, "days": workflowSleep}
	s, w := startWorkflowStack(t, ctx, Config{}, shapes, func(w *workflowApp) []WorkflowSpec {
		return []WorkflowSpec{
			{Slug: "nap", Code: w.sleepFlow(2 * time.Second)},
			{Slug: "short", Code: w.sleepFlow(short)},
			{Slug: "days", Code: w.sleepFlow(72 * time.Hour)},
		}
	})
	engines := []*Process{s.Process("engine-1"), s.Process("engine-2")}

	t.Run("WFL-073 the wake time passes while every engine is down: the run wakes once, late, and goes on", func(t *testing.T) {
		run, err := w.app.Trigger(ctx, "nap", "wake-while-down", nil)
		require.NoError(t, err)
		_, err = s.WaitWorkflowRun(ctx, run, "waiting")
		require.NoError(t, err)
		killDown(t, engines...)
		wait := readSleepWait(t, ctx, s, run)
		require.NoError(t, sleepCtx(ctx, time.Until(wait.due)+3*time.Second))
		state, _, err := s.WorkflowRunState(ctx, run)
		require.NoError(t, err)
		require.Equal(t, "waiting", state, "no engine runs the timer while they are down")

		started := time.Now()
		for _, p := range engines {
			require.NoError(t, p.Start(ctx))
		}
		waitCompleted(t, ctx, s, run)
		wait = readSleepWait(t, ctx, s, run)
		require.NotNil(t, wait.closed)
		assert.True(t, wait.closed.After(wait.due), "the wake is late: due %s, closed %s", wait.due, wait.closed)
		assert.Less(t, wait.closed.Sub(started), workflowWakeBound, "the wake after the restart")
		assert.Equal(t, 1, wakes(t, ctx, s, run), "the run is woken once")
		assertSavedOnce(t, ctx, s, w.app, run, []string{"a", "c"})
	})

	t.Run("DUR-080 an engine is killed during a sleep of 45 s: the run wakes on time from its timer", func(t *testing.T) {
		run, err := w.app.Trigger(ctx, "short", "short-sleep", nil)
		require.NoError(t, err)
		_, err = s.WaitWorkflowRun(ctx, run, "waiting")
		require.NoError(t, err)
		wait := readSleepWait(t, ctx, s, run)
		require.NoError(t, sleepCtx(ctx, time.Until(wait.due)/2))
		for _, p := range engines {
			require.NoError(t, p.Restart(ctx))
		}
		waitCompleted(t, ctx, s, run)
		wait = readSleepWait(t, ctx, s, run)
		require.NotNil(t, wait.closed)
		assert.False(t, wait.closed.Before(wait.due), "the run did not wake early: due %s, closed %s", wait.due, wait.closed)
		assert.Less(t, wait.closed.Sub(wait.due), workflowWakeBound, "the run woke on time")
		assert.Equal(t, 1, wakes(t, ctx, s, run))
	})

	t.Run("DUR-081 the engines are killed during a sleep of 3 days: the run wakes within the failover bound of its due time", func(t *testing.T) {
		run, err := w.app.Trigger(ctx, "days", "long-sleep", nil)
		require.NoError(t, err)
		_, err = s.WaitWorkflowRun(ctx, run, "waiting")
		require.NoError(t, err)
		wait := readSleepWait(t, ctx, s, run)
		assert.Greater(t, time.Until(wait.due), 71*time.Hour, "the sleep is due in 3 days")
		killDown(t, engines...)

		// The clock runs fast: the 3 days pass while the engines are down. The wait and its timer move to the
		// moment the accelerated clock reaches the due time.
		_, err = s.DB.Exec(ctx, `UPDATE workflow_run_waits SET due_at = now() + interval '2 seconds' WHERE id = $1::uuid`, wait.id)
		require.NoError(t, err)
		_, err = s.DB.Exec(ctx, `UPDATE timers SET fire_at = now() + interval '2 seconds' WHERE subject_id = $1`, wait.id)
		require.NoError(t, err)
		wait = readSleepWait(t, ctx, s, run)
		require.NoError(t, sleepCtx(ctx, 4*time.Second))
		state, _, err := s.WorkflowRunState(ctx, run)
		require.NoError(t, err)
		require.Equal(t, "waiting", state)

		for _, p := range engines {
			require.NoError(t, p.Start(ctx))
		}
		waitCompleted(t, ctx, s, run)
		wait = readSleepWait(t, ctx, s, run)
		require.NotNil(t, wait.closed)
		assert.Less(t, wait.closed.Sub(wait.due), workflowWakeBound+4*time.Second, "late by the time the engines were down and the failover bound")
		assert.Equal(t, 1, wakes(t, ctx, s, run))
		assertSavedOnce(t, ctx, s, w.app, run, []string{"a", "c"})
	})
}
