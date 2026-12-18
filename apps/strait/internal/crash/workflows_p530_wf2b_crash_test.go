//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/workflowclient"
)

// cleanupLedger is what the cleanups of a workflow report: the order in which their functions ran, and the
// idempotency key each of them ran with.
type cleanupLedger struct {
	mu    sync.Mutex
	order []string
	keys  map[string]map[string]struct{}
}

func (l *cleanupLedger) ran(name, key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.order = append(l.order, name)
	if l.keys == nil {
		l.keys = map[string]map[string]struct{}{}
	}
	if l.keys[name] == nil {
		l.keys[name] = map[string]struct{}{}
	}
	l.keys[name][key] = struct{}{}
}

func (l *cleanupLedger) ranOrder() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.order)
}

func (l *cleanupLedger) keysOf(name string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]string, 0, len(l.keys[name]))
	for k := range l.keys[name] {
		out = append(out, k)
	}
	return out
}

// deferFlow registers three cleanups, d1 to d3, then does one step. A cleanup makes its effect, once for each key,
// and then passes the gate cleanup:<name>.
func (w *workflowApp) deferFlow(ledger *cleanupLedger) workflowclient.Workflow {
	cleanup := func(name string) workflowclient.CleanupFunc {
		return func(ctx context.Context, step workflowclient.StepInfo) error {
			if _, err := w.app.StepEffect(step, `{"cleanup":"`+name+`"}`); err != nil {
				return err
			}
			ledger.ran(name, step.Key)
			return w.gate.at(ctx, "cleanup:"+name)
		}
	}
	return func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		for _, name := range []string{"d1", "d2", "d3"} {
			if err := c.Defer(name, cleanup(name)); err != nil {
				return nil, err
			}
		}
		if _, err := w.app.EffectStep(c, "work"); err != nil {
			return nil, err
		}
		return map[string]any{"done": true}, nil
	}
}

// cleanupRunOf is the id of the cleanup run of a parent run.
func cleanupRunOf(t *testing.T, ctx context.Context, s *Stack, parent string) string {
	t.Helper()
	var id string
	require.Eventually(t, func() bool {
		return s.DB.QueryRow(ctx, `SELECT cleanup_run_id::text FROM workflow_cleanups WHERE parent_run_id = $1::uuid`, parent).Scan(&id) == nil
	}, time.Minute, 100*time.Millisecond, "the parent has no cleanup run")
	return id
}

// TestWorkflowCleanupKill kills the engines in the middle of cleanup 2 of 3, after its effect and before it was saved.
func TestWorkflowCleanupKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	ledger := &cleanupLedger{}
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{}, func(w *workflowApp) []WorkflowSpec {
		return []WorkflowSpec{{Slug: "defers", Code: w.deferFlow(ledger)}}
	})
	engines := []*Process{s.Process("engine-1"), s.Process("engine-2")}

	t.Run("WFL-151 the engines are killed in the middle of cleanup 2 of 3: 3 is not repeated, 2 runs again with its key, 1 runs after", func(t *testing.T) {
		reached, release := w.gate.hold("cleanup:d2")
		defer release()
		run, err := w.app.Trigger(ctx, "defers", "cleanup-kill", nil)
		require.NoError(t, err)
		waitReached(t, ctx, reached)
		cleanup := cleanupRunOf(t, ctx, s, run)
		assert.Equal(t, []string{"d3", "d2"}, ledger.ranOrder(), "the cleanups run from the last registered down")
		saved := journalByName(t, ctx, s, cleanup)
		require.Contains(t, saved, "d3", "cleanup 3 was saved before cleanup 2 began")
		assert.Equal(t, "completed", saved["d3"].State)
		assert.NotContains(t, saved, "d2", "cleanup 2 made its effect and was not saved")
		firstKey := ledger.keysOf("d2")

		killDown(t, engines...)
		w.app.Stop()
		release()
		require.NoError(t, w.app.Restart(ctx))
		for _, p := range engines {
			require.NoError(t, p.Start(ctx))
		}
		waitCompleted(t, ctx, s, cleanup)
		waitCompleted(t, ctx, s, run)

		assert.Equal(t, []string{"d3", "d2", "d2", "d1"}, ledger.ranOrder(),
			"3 ran once, 2 ran again after the kill, and 1 ran after 2")
		assert.Equal(t, firstKey, ledger.keysOf("d2"), "cleanup 2 ran again with the key it had")
		for _, name := range []string{"d1", "d2", "d3"} {
			assert.Len(t, ledger.keysOf(name), 1, "cleanup %s ran under one key", name)
		}
		for key, n := range w.app.Effects() {
			assert.Equal(t, 1, n, "key %s made its effect %d times", key, n)
		}
		journal := journalByName(t, ctx, s, cleanup)
		require.Len(t, journal, 3, "one row for each cleanup")
		for _, name := range []string{"d1", "d2", "d3"} {
			assert.Equal(t, "completed", journal[name].State, "cleanup %s", name)
		}
		state, _, err := s.WorkflowRunState(ctx, run)
		require.NoError(t, err)
		assert.Equal(t, "completed", state, "the parent keeps its state")
	})
}

// TestWorkflowLeaseHandoff stops the engine that holds a call so that its lease runs out, lets a second engine
// take the run over, and then lets the first call go on.
func TestWorkflowLeaseHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{"steps": workflowSteps},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "steps", Code: w.stepsFlow(workflowSteps)}}
		})
	engine1, engine2 := s.Process("engine-1"), s.Process("engine-2")

	t.Run("WFL-227 two engines claim the run after a lease handoff: one write wins by its key and the first call cannot overwrite it", func(t *testing.T) {
		reached, release := w.gate.hold("b")
		defer release()
		require.NoError(t, s.PauseOutsideReaperCycle(ctx, engine2))
		run, err := w.app.Trigger(ctx, "steps", "lease-handoff", nil)
		require.NoError(t, err)
		waitReached(t, ctx, reached)
		require.NoError(t, engine2.Resume())
		require.Len(t, w.app.CallsOf(run), 1, "engine-1 made the first call")
		// Engine-1 stops with its call in flight and the code held before step b: nothing renews the lease.
		require.NoError(t, s.PauseOutsideReaperCycle(ctx, engine1))
		require.NoError(t, w.app.WaitCalls(ctx, run, 2))
		waitCompleted(t, ctx, s, run)
		calls := w.app.CallsOf(run)
		require.GreaterOrEqual(t, len(calls), 2)
		assert.Greater(t, calls[len(calls)-1].Claim, calls[0].Claim, "engine-2 took the run over with a newer claim")
		journal := journalByName(t, ctx, s, run)
		require.Len(t, journal, len(workflowSteps.Steps))
		var moves int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM tracelog.workflow_moves WHERE run_id = $1`, run).Scan(&moves))

		// The first call goes on with its stale claim: its save of step b must not overwrite the newer row.
		release()
		require.NoError(t, sleepCtx(ctx, 5*time.Second))
		require.NoError(t, engine1.Resume())
		require.NoError(t, sleepCtx(ctx, 5*time.Second))
		assert.Equal(t, journal, journalByName(t, ctx, s, run), "the call that lost its lease changed no row")
		var after int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM tracelog.workflow_moves WHERE run_id = $1`, run).Scan(&after))
		assert.Equal(t, moves, after, "and moved nothing")
		assertEachStepOnce(t, w, run, workflowSteps.Steps, 2)
		state, _, err := s.WorkflowRunState(ctx, run)
		require.NoError(t, err)
		assert.Equal(t, "completed", state)
	})
}

// waitFlow is step a, a wait for the event named by the input, an invoke of the workflow child, and step c.
func (w *workflowApp) waitFlow() workflowclient.Workflow {
	return func(c *workflowclient.Context, input jsontext.Value) (any, error) {
		var in struct {
			Event string `json:"event"`
		}
		if err := json.Unmarshal(input, &in); err != nil {
			return nil, err
		}
		if _, err := w.app.EffectStep(c, "a"); err != nil {
			return nil, err
		}
		if _, _, err := c.WaitForEvent("approval", in.Event, nil, 0); err != nil {
			return nil, err
		}
		if _, err := c.Invoke("child", workflowclient.Target{Kind: "workflow", Slug: "child"}, nil, 0); err != nil {
			return nil, err
		}
		if _, err := w.app.EffectStep(c, "c"); err != nil {
			return nil, err
		}
		return map[string]any{"done": true}, nil
	}
}

// TestWorkflowKillInWaits kills the engines while a run waits for an event and while it waits for its child.
func TestWorkflowKillInWaits(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{}, func(w *workflowApp) []WorkflowSpec {
		return []WorkflowSpec{
			{Slug: "waiter", Code: w.waitFlow()},
			{Slug: "child", Code: w.sleepFlow(4 * time.Second)},
		}
	})
	engines := []*Process{s.Process("engine-1"), s.Process("engine-2")}
	children := func(run string) int {
		var n int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM runs WHERE parent_run_id = $1::uuid`, run).Scan(&n))
		return n
	}

	t.Run("WFL-228 the engines are killed while a run waits for an event and while it waits for its child: no second child, no lost wait", func(t *testing.T) {
		const event = "wfl-228-approval"
		run, err := w.app.Trigger(ctx, "waiter", "kill-in-waits", map[string]any{"event": event})
		require.NoError(t, err)
		_, err = s.WaitWorkflowRun(ctx, run, "waiting")
		require.NoError(t, err)
		require.Zero(t, children(run), "the run waits for its event")

		// Killed while the run waits for the event, which comes while the engines are down.
		killDown(t, engines...)
		require.NoError(t, s.SendEvent(ctx, event))
		for _, p := range engines {
			require.NoError(t, p.Start(ctx))
		}
		require.Eventually(t, func() bool { return children(run) >= 1 }, workflowWakeBound+recoveryBound, 100*time.Millisecond,
			"the event was found again after failover and the run invoked its child")

		// Killed again while the run waits for the child.
		killDown(t, engines...)
		for _, p := range engines {
			require.NoError(t, p.Start(ctx))
		}
		waitCompleted(t, ctx, s, run)

		assert.Equal(t, 1, children(run), "the child was created once")
		var child string
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT id::text FROM runs WHERE parent_run_id = $1::uuid`, run).Scan(&child))
		state, _, err := s.WorkflowRunState(ctx, child)
		require.NoError(t, err)
		assert.Equal(t, "completed", state)
		journal := journalByName(t, ctx, s, run)
		for _, name := range []string{"a", "approval", "child", "c"} {
			if assert.Contains(t, journal, name, "journal of %s", run) {
				assert.Equal(t, "completed", journal[name].State, "step %s", name)
			}
		}
		var waits, open, withChild int
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT count(*), count(*) FILTER (WHERE closed_at IS NULL), count(*) FILTER (WHERE child_run_id IS NOT NULL)
			FROM workflow_run_waits WHERE run_id = $1::uuid`, run).Scan(&waits, &open, &withChild))
		assert.Equal(t, 2, waits, "one wait for the event and one for the child")
		assert.Zero(t, open, "no wait is lost")
		assert.Equal(t, 1, withChild)
		for key, n := range w.app.Effects() {
			assert.Equal(t, 1, n, "key %s made its effect %d times", key, n)
		}
	})
}
