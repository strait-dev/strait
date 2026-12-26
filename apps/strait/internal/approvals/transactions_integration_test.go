//go:build integration

package approvals_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/store"
)

type brokenChannel struct{ approvals.Dashboard }

var errBroken = errors.New("broken on purpose")

func (brokenChannel) Notify(context.Context, *store.Queries, store.ProjectScope, []approvals.Notice) error {
	return errBroken
}

func TestAllOrNothing(t *testing.T) {
	broken := func() error { return errBroken }
	for name, breakIt := range map[string]func(*testing.T, *world){
		"PIPE-187 APPR-088 the notice fails": func(t *testing.T, w *world) {
			var err error
			w.s, err = newService(w.q, w.runs, brokenChannel{})
			require.NoError(t, err)
		},
		"APPR-088 the wake fails": func(t *testing.T, w *world) {
			w.onRuns(t, testRuns{q: w.q, wake: broken})
		},
		"APPR-088 the last moment before the commit fails": func(t *testing.T, w *world) {
			w.onRuns(t, testRuns{q: w.q, commit: broken})
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newWorld(t)
			w.channel(t, "")
			healthy, runs := w.s, w.runs
			a := w.step(t, func(r *approvals.StepRequest) { r.Timeout = time.Hour })

			unchanged := func() {
				t.Helper()
				assert.Equal(t, approvals.StatePending, state(t, a))
				assert.Zero(t, decisions(t, a))
				assert.Zero(t, wakes(t, a))
				assert.Equal(t, []string{"approval.requested"}, recorded(t, a))
				assert.Equal(t, []string{"approval.created"}, announced(t, a))
				assert.Equal(t, []string{"approval.requested"}, noticed(t, a))
			}
			breakIt(t, w)
			_, err := w.s.Decide(t.Context(), w.scope, w.user("ana"), approve(a))
			require.ErrorIs(t, err, errBroken)
			unchanged()

			elapse(t, a.ID, time.Hour)
			require.ErrorIs(t, w.fire(t.Context(), a.ID), errBroken)
			unchanged()
			assert.Equal(t, 2, scan[int](t, `SELECT count(*) FROM timers WHERE subject_id = $1`, a.ID), "the timers of the reminder and the expiry are still there")

			w.s, w.runs = healthy, runs
			require.NoError(t, w.fire(t.Context(), a.ID))
			settled(t, a)
		})
	}

	t.Run("APPR-088 a request that rolls back leaves nothing", func(t *testing.T) {
		w := newWorld(t)
		run := w.run(t)
		w.runs.commit = func() error { return errBroken }
		_, err := w.requestAction(t.Context(), approvals.ActionRequest{ActionID: newID(), RunID: run})
		require.ErrorIs(t, err, errBroken)
		for _, table := range []string{"approvals", "timers", "record_entries"} {
			assert.Zero(t, scan[int](t, `SELECT count(*) FROM `+table+` WHERE project_id = $1`, w.project), table)
		}
		assert.Zero(t, scan[int](t, `SELECT count(*) FROM event_outbox WHERE project_id = $1 AND topic LIKE 'approval.%'`, w.project))
	})
}
