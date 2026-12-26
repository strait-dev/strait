//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/testutil/tasks"
	"strait/internal/workflowclient"
)

// waitReached waits for the code of a workflow to get to a gate.
func waitReached(t *testing.T, ctx context.Context, reached <-chan struct{}) {
	t.Helper()
	select {
	case <-reached:
	case <-ctx.Done():
		require.FailNow(t, "the code did not reach the gate", ctx.Err())
	case <-time.After(time.Minute):
		require.FailNow(t, "the code did not reach the gate in a minute")
	}
}

// runOutput is the output a completed run saved.
func runOutput(t *testing.T, ctx context.Context, s *Stack, runID string) string {
	t.Helper()
	var out *string
	require.NoError(t, s.DB.QueryRow(ctx, `SELECT result::text FROM runs WHERE id = $1::uuid`, runID).Scan(&out))
	if out == nil {
		return ""
	}
	return *out
}

// assertEachStepOnce checks that each step of a run made its effect once, and that a step function ran at most
// runs times.
func assertEachStepOnce(t *testing.T, w *workflowApp, runID string, steps []string, runs int) {
	t.Helper()
	effects, ran := w.app.RunEffects(runID), w.app.RunStepRuns(runID)
	for _, name := range steps {
		assert.Equal(t, 1, effects[name], "step %s of %s made its effect %d times", name, runID, effects[name])
		assert.LessOrEqual(t, ran[name], runs, "step %s of %s ran %d times", name, runID, ran[name])
	}
}

// TestWorkflowKillAfterEveryJournalPoint kills the engines and the customer's process together after each
// journal point of a three-step run: before step 1, after each save, and after the last one. Every run completes
// with the journal and the output of a run with no kill, and each step makes its effect once.
func TestWorkflowKillAfterEveryJournalPoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{"steps": workflowSteps},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "steps", Code: w.stepsFlow(workflowSteps)}}
		})
	engines := []*Process{s.Process("engine-1"), s.Process("engine-2")}

	base, err := w.app.Trigger(ctx, "steps", "no-kill", nil)
	require.NoError(t, err)
	waitCompleted(t, ctx, s, base)
	baseJournal := journalByName(t, ctx, s, base)
	baseOutput := runOutput(t, ctx, s, base)
	require.NotEmpty(t, baseOutput)

	gates := append(append([]string{}, workflowSteps.Steps...), "end")
	for k, gate := range gates {
		t.Run(fmt.Sprintf("DUR-107 a kill after journal point %d of %d: the run completes as it does with no kill", k, len(workflowSteps.Steps)), func(t *testing.T) {
			reached, release := w.gate.hold(gate)
			defer release()
			run, err := w.app.Trigger(ctx, "steps", fmt.Sprintf("point-%d", k), nil)
			require.NoError(t, err)
			waitReached(t, ctx, reached)
			assert.Len(t, journalByName(t, ctx, s, run), k, "the run is at journal point %d", k)
			killDown(t, engines...)
			w.app.Stop()
			release()
			require.NoError(t, w.app.Restart(ctx))
			for _, p := range engines {
				require.NoError(t, p.Start(ctx))
			}
			waitCompleted(t, ctx, s, run)
			journal := journalByName(t, ctx, s, run)
			require.Len(t, journal, len(baseJournal))
			for name, row := range baseJournal {
				assert.Equal(t, row.Result, journal[name].Result, "step %s", name)
			}
			assert.JSONEq(t, baseOutput, runOutput(t, ctx, s, run))
			assertEachStepOnce(t, w, run, workflowSteps.Steps, 1)
		})
	}
}

// TestWorkflowProcessFaults holds a run in the middle of its call, at step b, and kills, stops or drains the
// process that holds it there.
func TestWorkflowProcessFaults(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(20*time.Minute))
	defer cancel()
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{"steps": workflowSteps},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "steps", Code: w.stepsFlow(workflowSteps)}}
		})
	engine1, engine2 := s.Process("engine-1"), s.Process("engine-2")

	// heldOnEngine1 starts a run with engine-2 paused, so engine-1 makes its call, and holds the code at gate.
	heldAt := func(t *testing.T, gate, key string) (run string, release func()) {
		t.Helper()
		reached, release := w.gate.hold(gate)
		require.NoError(t, s.PauseOutsideReaperCycle(ctx, engine2))
		run, err := w.app.Trigger(ctx, "steps", key, nil)
		require.NoError(t, err)
		waitReached(t, ctx, reached)
		require.NoError(t, engine2.Resume())
		require.Len(t, w.app.CallsOf(run), 1)
		return run, release
	}
	// heldOnEngine1 holds the code of a call engine-1 makes before step b.
	heldOnEngine1 := func(t *testing.T, key string) (run string, release func()) {
		t.Helper()
		return heldAt(t, "b", key)
	}

	t.Run("DUR-023 the engine is killed during the call: the next owner calls again with the same key and the run finishes", func(t *testing.T) {
		run, release := heldOnEngine1(t, "mid-call")
		defer release()
		require.NoError(t, engine1.Kill())
		w.app.Stop()
		release()
		require.NoError(t, w.app.Restart(ctx))
		require.NoError(t, engine1.Start(ctx))
		waitCompleted(t, ctx, s, run)
		calls := w.app.CallsOf(run)
		require.GreaterOrEqual(t, len(calls), 2, "the next owner called again")
		for _, c := range calls {
			assert.Equal(t, calls[0].IdempotencyKey, c.IdempotencyKey, "every call of the run carries one key")
		}
		assertEachStepOnce(t, w, run, workflowSteps.Steps, 1)
	})

	t.Run("WFL-222 the engine is killed after the customer's side effect and before its result is saved: one row, one effect", func(t *testing.T) {
		// The customer's side effect of b is done and its save not sent when the engine and the customer's
		// process die: the next call runs b again with the same key, which the customer dedupes.
		run, release := heldAt(t, "effect:b", "after-effect")
		defer release()
		require.NoError(t, engine1.Kill())
		w.app.Stop()
		release()
		require.NoError(t, w.app.Restart(ctx))
		require.NoError(t, engine1.Start(ctx))
		waitCompleted(t, ctx, s, run)
		journal := journalByName(t, ctx, s, run)
		assert.Len(t, journal, len(workflowSteps.Steps), "one journal row for each step")
		calls := w.app.CallsOf(run)
		require.GreaterOrEqual(t, len(calls), 2)
		assert.Equal(t, calls[0].IdempotencyKey, calls[len(calls)-1].IdempotencyKey, "the call is repeated with the same key")
		assert.Equal(t, 2, w.app.RunStepRuns(run)["b"], "b ran again after its effect, with its unsaved result lost")
		assertEachStepOnce(t, w, run, workflowSteps.Steps, 2)
	})

	t.Run("WFL-225 the customer's process dies in the middle of a step: Strait retries the call by policy with the same key", func(t *testing.T) {
		run, release := heldOnEngine1(t, "customer-dies")
		defer release()
		w.app.Stop()
		release()
		require.NoError(t, sleepCtx(ctx, time.Second))
		require.NoError(t, w.app.Restart(ctx))
		waitCompleted(t, ctx, s, run)
		calls := w.app.CallsOf(run)
		require.GreaterOrEqual(t, len(calls), 2, "the failed call was retried")
		assert.Equal(t, calls[0].IdempotencyKey, calls[len(calls)-1].IdempotencyKey)
		assertEachStepOnce(t, w, run, workflowSteps.Steps, 1)
	})

	t.Run("DUR-027 a stopped engine wakes after the takeover: its late answer changes nothing", func(t *testing.T) {
		run, release := heldOnEngine1(t, "stopped-engine")
		defer release()
		require.NoError(t, s.PauseOutsideReaperCycle(ctx, engine1))
		release()
		// The customer saves b and c, which keep the lease, and answers the stopped engine. Its lease then runs
		// out, and engine-2 takes the run over and completes it.
		waitCompleted(t, ctx, s, run)
		journal := journalByName(t, ctx, s, run)
		calls := w.app.CallsOf(run)
		require.GreaterOrEqual(t, len(calls), 2, "engine-2 called the run again")
		var moves int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM tracelog.workflow_moves WHERE run_id = $1`, run).Scan(&moves))

		require.NoError(t, engine1.Resume())
		require.NoError(t, sleepCtx(ctx, 5*time.Second))
		state, _, err := s.WorkflowRunState(ctx, run)
		require.NoError(t, err)
		assert.Equal(t, "completed", state)
		assert.Equal(t, journal, journalByName(t, ctx, s, run), "the late answer changed no journal row")
		var after int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM tracelog.workflow_moves WHERE run_id = $1`, run).Scan(&after))
		assert.Equal(t, moves, after, "the late answer moved nothing")
		assertEachStepOnce(t, w, run, workflowSteps.Steps, 1)
	})

	t.Run("DUR-028 SIGTERM during a call that ends within the grace: the draining engine finishes it", func(t *testing.T) {
		run, release := heldOnEngine1(t, "drain-in-grace")
		defer release()
		// The code goes on a second after the signal, inside the grace of the drain.
		timer := time.AfterFunc(time.Second, release)
		defer timer.Stop()
		require.NoError(t, engine1.Terminate(ctx))
		assert.False(t, engine1.SelfKilled())
		require.NoError(t, engine1.Start(ctx))
		waitCompleted(t, ctx, s, run)
		assert.Len(t, w.app.CallsOf(run), 1, "the call that was in flight ended the run")
		assertEachStepOnce(t, w, run, workflowSteps.Steps, 1)
	})

	t.Run("DUR-028 SIGTERM during a call that outlasts the grace: the run is handed back and replayed, nothing is lost", func(t *testing.T) {
		run, release := heldOnEngine1(t, "drain-past-grace")
		defer release()
		dctx, dcancel := context.WithTimeout(ctx, time.Minute)
		defer dcancel()
		// The held call ends with its connection. Releasing it here as well could let it go on into step b while
		// the next call runs that step.
		require.NoError(t, engine1.Terminate(dctx), "the engine stops after its grace")
		require.NoError(t, engine1.Start(ctx))
		waitCompleted(t, ctx, s, run)
		assert.GreaterOrEqual(t, len(w.app.CallsOf(run)), 2, "the run was called again")
		assertEachStepOnce(t, w, run, workflowSteps.Steps, 1)
	})
}

// thirtySteps is a workflow of 30 steps.
var thirtySteps = func() WorkflowShape {
	shape := WorkflowShape{}
	for i := 1; i <= 30; i++ {
		shape.Steps = append(shape.Steps, fmt.Sprintf("s%02d", i))
	}
	return shape
}()

// slowFlow runs the steps of shape one after the other, each taking d before its effect.
func (w *workflowApp) slowFlow(shape WorkflowShape, d time.Duration) workflowclient.Workflow {
	return func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		for _, name := range shape.Steps {
			if _, err := w.app.SlowStep(c, name, d); err != nil {
				return nil, err
			}
		}
		return map[string]any{"done": len(shape.Steps)}, nil
	}
}

// TestWorkflowKillEverySecond kills a random process (the API or an engine) every second for a minute while
// 30-step runs go on. A slow machine takes longer than a minute to restart a process 60 times, so runs keep
// starting until the last kill: a run takes at least 30 seconds, so one is always under way.
func TestWorkflowKillEverySecond(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{"thirty": thirtySteps},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "thirty", Code: w.slowFlow(thirtySteps, time.Second)}}
		})
	runs := make([]string, 0, 16)
	trigger := func() error {
		run, err := w.app.Trigger(ctx, "thirty", fmt.Sprintf("thirty-%d", len(runs)), nil)
		if err == nil {
			runs = append(runs, run)
		}
		return err
	}
	for range 3 {
		require.NoError(t, trigger())
	}
	killsOver := make(chan struct{})
	var triggerErr error
	more := tasks.New(t)
	more.Go(func() {
		every := time.NewTicker(15 * time.Second)
		defer every.Stop()
		for triggerErr == nil {
			select {
			case <-killsOver:
				return
			case <-every.C:
				triggerErr = trigger()
			}
		}
	})
	stats, err := RunKills(ctx, KillPlan{Kills: 60, Targets: s.Processes(), MinGap: time.Second, MaxGap: time.Second})
	close(killsOver)
	more.Wait()
	require.NoError(t, triggerErr, "trigger a run during the kills")
	require.NoError(t, err, "%s", stats)
	t.Logf("kills: %s", stats)
	open := 0
	for _, run := range runs {
		if state, _, err := s.WorkflowRunState(ctx, run); err == nil && state != "completed" {
			open++
		}
	}

	t.Run("WFL-226 a kill every second for a minute during 30-step runs: each run completes and saves each step once", func(t *testing.T) {
		assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
		assert.Positive(t, open, "the minute of kills ended with runs still going")
		for _, run := range runs {
			waitCompleted(t, ctx, s, run)
			journal := journalByName(t, ctx, s, run)
			assert.Len(t, journal, len(thirtySteps.Steps), "one journal row for each step of %s", run)
			for _, name := range thirtySteps.Steps {
				assert.JSONEq(t, `{"step":"`+name+`"}`, journal[name].Result, "step %s of %s", name, run)
			}
			effects := w.app.RunEffects(run)
			for _, name := range thirtySteps.Steps {
				assert.Equal(t, 1, effects[name], "step %s of %s made its effect %d times", name, run, effects[name])
			}
			t.Logf("run %s: %d calls", run, len(w.app.CallsOf(run)))
		}
	})
}
