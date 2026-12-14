//go:build integration

package approvals_test

import (
	"context"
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

// pipelineRun adds a pipeline run to the project in the given status.
func (w *world) pipelineRun(t *testing.T, status string) string {
	t.Helper()
	pipelineID, runID := newID(), newID()
	execSQL(t, `INSERT INTO pipelines (id, project_id, name, slug) VALUES ($1::uuid, $2, $1::uuid::text, $1::uuid::text)`, pipelineID, w.project)
	execSQL(t, `INSERT INTO pipeline_runs (id, pipeline_id, project_id, status, triggered_by) VALUES ($1, $2, $3, $4, 'manual')`,
		runID, pipelineID, w.project, status)
	return runID
}

func TestPipelineRuns(t *testing.T) {
	// asked is a world whose runs are pipeline runs, with one waiting approval.
	asked := func(t *testing.T, wake approvals.Waker) (*world, *approvals.Service, *approvals.Approval) {
		t.Helper()
		w := newWorld(t)
		w.route(t, nil)
		runs := approvals.NewPipelineRuns(w.q, wake)
		s, err := newService(w.q, runs)
		require.NoError(t, err)
		runID := w.pipelineRun(t, "running")
		var a *approvals.Approval
		require.NoError(t, runs.InTx(w.ctx(t), func(ctx context.Context, tx approvals.Tx) (err error) {
			a, err = s.RequestStep(ctx, tx.Queries(), w.scope, approvals.StepRequest{StepRunID: newID(), RunID: runID, Approvers: []string{"ana"}})
			return err
		}))
		return w, s, a
	}

	t.Run("APPR-036 the outcome of an answer is handed over in its transaction, once", func(t *testing.T) {
		var woken []approvals.Outcome
		w, s, a := asked(t, func(ctx context.Context, _ *store.Queries, outcomes []approvals.Outcome) error {
			_, inTx := store.TxFromContext(ctx)
			assert.True(t, inTx)
			woken = append(woken, outcomes...)
			return nil
		})
		_, err := s.Decide(w.ctx(t), w.scope, w.user("ana"), approve(a))
		require.NoError(t, err)
		require.Len(t, woken, 1)
		assert.True(t, woken[0].Approved())
		assert.Equal(t, a.RunID, woken[0].Approval.RunID)
	})

	t.Run("APPR-036 an answer is not stored while nothing can wake its run", func(t *testing.T) {
		w, s, a := asked(t, nil)
		_, err := s.Decide(w.ctx(t), w.scope, w.user("ana"), approve(a))
		require.Error(t, err)
		assert.Equal(t, approvals.StatePending, state(t, a))
		assert.Zero(t, decisions(t, a))
	})

	t.Run("APPR-039 only runs of the named project that have not ended are open", func(t *testing.T) {
		w, other := newWorld(t), newWorld(t)
		open, ended, foreign := w.pipelineRun(t, "running"), w.pipelineRun(t, "canceled"), other.pipelineRun(t, "running")
		require.NoError(t, approvals.NewPipelineRuns(w.q, nil).InTx(store.PlatformContext(t.Context(), store.PlatformPipeline),
			func(ctx context.Context, tx approvals.Tx) error {
				got, err := tx.LockRuns(ctx, []approvals.Run{
					{ProjectID: w.project, RunID: open}, {ProjectID: w.project, RunID: ended}, {ProjectID: w.project, RunID: foreign},
				})
				assert.Equal(t, []approvals.Run{{ProjectID: w.project, RunID: open}}, got)
				return err
			}))
	})
}
