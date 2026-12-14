//go:build integration

package approvals_test

import (
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/pipelines"
	"strait/internal/store"
)

// fireDriver fires one batch the way the timer leader does, with the approvals
// module as the owner of its kinds.
func (w *world) fireDriver(t *testing.T) int {
	t.Helper()
	logger := slog.New(slog.DiscardHandler)
	driver := pipelines.NewTimerDriver(w.q, pipelines.NewStepCallback(w.q, nil, logger), "", logger, w.s)
	taken, err := driver.FireDue(store.PlatformContext(t.Context(), store.PlatformPipeline))
	require.NoError(t, err)
	return taken
}

func clearTimers(t *testing.T) {
	t.Helper()
	execSQL(t, `DELETE FROM timers`)
}

func TestTimerDriverFiresApprovals(t *testing.T) {
	t.Run("APPR-030 the timer driver expires an approval nobody answered, once", func(t *testing.T) {
		clearTimers(t)
		w := newWorld(t)
		w.route(t, nil)
		a := w.action(t)
		assert.Zero(t, w.fireDriver(t), "nothing is due yet")

		elapse(t, a.ID, time.Hour)
		assert.Equal(t, 1, w.fireDriver(t))
		assert.Equal(t, approvals.StateExpired, state(t, a))
		assert.Equal(t, 1, wakes(t, a))
		assert.Zero(t, w.fireDriver(t), "a fired timer is gone")
		assert.Equal(t, 1, wakes(t, a))
	})

	t.Run("APPR-031 the timer driver escalates an approval and expires it later", func(t *testing.T) {
		clearTimers(t)
		w := newWorld(t)
		w.route(t, func(r *approvals.Route) { r.EscalateTo, r.EscalateAfter = []string{"cy"}, 30*time.Minute })
		a := w.action(t)
		elapse(t, a.ID, 30*time.Minute)
		assert.Equal(t, 1, w.fireDriver(t))
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Equal(t, []string{approvals.ActionRequested, approvals.ActionEscalated}, recorded(t, a))

		elapse(t, a.ID, 30*time.Minute)
		assert.Equal(t, 1, w.fireDriver(t))
		assert.Equal(t, approvals.StateExpired, state(t, a))
	})

	t.Run("DUR-084 an approval whose wake fails delays only itself and is never dropped", func(t *testing.T) {
		clearTimers(t)
		w := newWorld(t)
		w.route(t, nil)
		stuck := w.action(t)
		others := []*approvals.Approval{w.action(t), w.action(t)}
		w.onRuns(t, testRuns{q: w.q, failWakeOf: stuck.RunID})
		execSQL(t, `UPDATE timers SET attempts = 40 WHERE subject_id = $1`, stuck.ID)
		for _, a := range append(others, stuck) {
			elapse(t, a.ID, time.Hour)
		}
		assert.Equal(t, 3, w.fireDriver(t))
		for _, a := range others {
			assert.Equal(t, approvals.StateExpired, state(t, a))
			assert.Equal(t, 1, wakes(t, a))
		}
		assert.Equal(t, approvals.StatePending, state(t, stuck))
		assert.Equal(t, []string{approvals.ActionRequested}, recorded(t, stuck))
		assert.Equal(t, 41, scan[int](t, `SELECT attempts FROM timers WHERE subject_id = $1 AND fire_at > now()`, stuck.ID))
		assert.Zero(t, scan[int](t, `SELECT count(*) FROM pipeline_dead_letters WHERE subject_id = $1`, stuck.ID))

		w.onRuns(t, testRuns{q: w.q})
		elapse(t, stuck.ID, 10*time.Minute)
		assert.Equal(t, 1, w.fireDriver(t))
		assert.Equal(t, approvals.StateExpired, state(t, stuck))
		assert.Equal(t, 1, wakes(t, stuck))
	})
}
