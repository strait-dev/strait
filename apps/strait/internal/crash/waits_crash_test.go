//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// heldWait is the first step of a pipeline run, which waits, and what follows from its end.
type heldWait struct {
	Wait, Step string
	// Next is how many job runs the step after it has.
	Next int
	Run  string
}

func readHeldWait(ctx context.Context, t *testing.T, s *Stack, runID string) heldWait {
	t.Helper()
	var held heldWait
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT w.status, p.status, r.state,
		       (SELECT count(*) FROM runs c JOIN pipeline_step_runs a ON a.id = c.pipeline_step_run_id
		        WHERE a.pipeline_run_id = r.id AND a.step_ref = 'after')
		FROM runs r JOIN run_waits w ON w.pipeline_run_id = r.id JOIN pipeline_step_runs p ON p.id = w.pipeline_step_run_id
		WHERE r.id = $1`, runID).Scan(&held.Wait, &held.Step, &held.Run, &held.Next))
	return held
}

// TestWaitsSurviveACrash kills the engine, which leads the timers, while runs wait for an event or a
// time. A wait is a row and a timer, so it needs no process: what comes while none runs is applied
// once by the next one.
func TestWaitsSurviveACrash(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s := Start(t, Config{Processes: []ProcessSpec{{Name: "api", Mode: ModeAPI}, {Name: "engine-1", Mode: ModeEngine}}})
	watchPipelines(t, s)
	engine := s.Process("engine-1")

	start := func(t *testing.T, name string, first map[string]any) (runID string) {
		t.Helper()
		first["step_ref"] = "first"
		pipelineID := shapePipeline(ctx, t, s, name, []map[string]any{
			first, {"step_ref": "after", "depends_on": []string{"first"}},
		})
		runID, err := s.TriggerPipeline(ctx, pipelineID, uuid.NewString())
		require.NoError(t, err)
		return runID
	}
	kill := func(t *testing.T) {
		t.Helper()
		require.NoError(t, engine.Kill())
		require.NoError(t, waitExit(ctx, engine))
	}
	becomes := func(t *testing.T, runID string, want heldWait) {
		t.Helper()
		require.Eventually(t, func() bool { return readHeldWait(ctx, t, s, runID) == want },
			recoveryBound, 100*time.Millisecond, "want %+v", want)
	}
	waitFor := func(name string) map[string]any {
		return map[string]any{
			"step_type": string(domain.PipelineStepTypeWaitForEvent), "event_key": name, "event_timeout_secs": 3 * 24 * 3600,
		}
	}
	due := func(t *testing.T, runID, kind string) time.Duration {
		t.Helper()
		var seconds float64
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT extract(epoch FROM fire_at - now())::float8 FROM timers
			WHERE kind = $2 AND subject_id IN (SELECT id FROM run_waits WHERE pipeline_run_id = $1)`, runID, kind).Scan(&seconds))
		return time.Duration(seconds * float64(time.Second))
	}
	expire := func(t *testing.T, runID string) {
		t.Helper()
		var waitID string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT id FROM run_waits WHERE pipeline_run_id = $1`, runID).Scan(&waitID))
		require.NoError(t, s.ExpireWait(ctx, waitID))
	}
	waiting := heldWait{Wait: "waiting", Step: "waiting", Run: "running"}
	finished := heldWait{Wait: "received", Step: "completed", Next: 1, Run: "completed"}

	t.Run("PIPE-110 a short and a long sleep are rows that a killed engine leaves as they are", func(t *testing.T) {
		sleep := func(secs int) map[string]any {
			return map[string]any{"step_type": string(domain.PipelineStepTypeSleep), "sleep_duration_secs": secs}
		}
		short, long := start(t, "sleep-5s", sleep(5)), start(t, "sleep-1d", sleep(24*3600))
		kill(t)
		require.Equal(t, waiting, readHeldWait(ctx, t, s, short))
		assert.InDelta(t, 24*3600, due(t, long, "sleep").Seconds(), 60)
		require.NoError(t, sleepCtx(ctx, 5*time.Second))

		require.NoError(t, engine.Start(ctx))

		becomes(t, short, finished)
		assert.Equal(t, waiting, readHeldWait(ctx, t, s, long), "the long sleep goes on")
		assert.InDelta(t, 24*3600, due(t, long, "sleep").Seconds(), 5*60)
	})

	t.Run("PIPE-197 an event that comes while the engine is down completes its step once", func(t *testing.T) {
		runID := start(t, "down", waitFor("down-key"))
		kill(t)
		require.NoError(t, s.SendEvent(ctx, "down-key"))
		require.Equal(t, waiting, readHeldWait(ctx, t, s, runID), "no process could apply it yet")

		startArmed(ctx, t, engine, crashpoint.TimersBeforeCommit)
		require.NoError(t, waitExit(ctx, engine))
		assert.Equal(t, waiting, readHeldWait(ctx, t, s, runID), "a killed delivery leaves nothing behind")

		require.NoError(t, engine.Start(ctx))
		becomes(t, runID, finished)
	})

	t.Run("DUR-083 an event and the timeout of one wait that both come while the engine is down end it once", func(t *testing.T) {
		runID := start(t, "both", waitFor("both-key"))
		assert.InDelta(t, 3*24*3600, due(t, runID, "event_timeout").Seconds(), 60)
		kill(t)
		require.NoError(t, s.SendEvent(ctx, "both-key"))
		expire(t, runID)

		require.NoError(t, engine.Start(ctx))

		becomes(t, runID, finished)
	})

	t.Run("DUR-083 an event that comes after the timeout changes nothing", func(t *testing.T) {
		runID := start(t, "late", waitFor("late-key"))
		kill(t)
		expire(t, runID)
		require.NoError(t, engine.Start(ctx))
		timedOut := heldWait{Wait: "timed_out", Step: "failed", Run: "failed"}
		becomes(t, runID, timedOut)

		require.NoError(t, s.SendEvent(ctx, "late-key"))
		require.Eventually(t, func() bool {
			var delivered bool
			return s.DB.QueryRow(ctx, `SELECT delivered_at IS NOT NULL FROM events WHERE event_key = 'late-key'`).Scan(&delivered) == nil && delivered
		}, time.Minute, 100*time.Millisecond)
		assert.Equal(t, timedOut, readHeldWait(ctx, t, s, runID))
	})
}
