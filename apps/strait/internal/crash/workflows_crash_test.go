//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/workflowclient"
)

// The crash suite of code-first workflows (P5-26). Each test runs the real binary with the real client of the
// protocol (internal/workflowclient) as the customer's serve(), kills processes at the kill points of the call
// and the save, and checks from the database and the customer's side that a saved step never runs again, a
// step that runs again keeps its key, and every run ends. WatchWorkflows checks every run against
// specs/workflowcall across the kills.

// workflowSteps is the shape of stepsFlow: three steps that make an effect, a, b and c.
var workflowSteps = WorkflowShape{Steps: []string{"a", "b", "c"}}

// workflowSleep is the shape of sleepFlow: step a, a sleep, step c, the workflow of specs/workflowcall.
var workflowSleep = WorkflowShape{Steps: []string{"a", "nap", "c"}, Wait: "nap"}

// workflowApp holds the app a workflow's code reports its effects to: the code is written before the app that
// serves it exists. Its gate can hold the code before a step.
type workflowApp struct {
	app  *WorkflowApp
	gate stepGate
}

// stepGate holds the code of a workflow before a step, once, so a test can kill processes while the call is
// in flight with the steps before it saved.
type stepGate struct {
	mu      sync.Mutex
	step    string
	reached chan struct{}
	release chan struct{}
}

// hold arms the gate before the step name. reached closes when the code gets there; release lets it go on.
func (g *stepGate) hold(name string) (reached <-chan struct{}, release func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.step, g.reached, g.release = name, make(chan struct{}), make(chan struct{})
	rel := g.release
	var once sync.Once
	return g.reached, func() { once.Do(func() { close(rel) }) }
}

// at is where the code of a workflow passes the gate before the step name. An armed gate holds it once.
func (g *stepGate) at(ctx context.Context, name string) error {
	g.mu.Lock()
	if g.step != name {
		g.mu.Unlock()
		return nil
	}
	reached, release := g.reached, g.release
	g.step = ""
	g.mu.Unlock()
	close(reached)
	select {
	case <-release:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("held before step %s: %w", name, ctx.Err())
	}
}

// stepsFlow runs the steps of shape one after the other, each an effect.
func (w *workflowApp) stepsFlow(shape WorkflowShape) workflowclient.Workflow {
	return func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		for _, name := range shape.Steps {
			if err := w.gate.at(c.Context(), name); err != nil {
				return nil, err
			}
			effect := func(ctx context.Context) error { return w.gate.at(ctx, "effect:"+name) }
			if _, err := w.app.StepThen(c, name, 0, effect); err != nil {
				return nil, err
			}
		}
		if err := w.gate.at(c.Context(), "end"); err != nil {
			return nil, err
		}
		return map[string]any{"done": len(shape.Steps)}, nil
	}
}

// sleepFlow is step a, a sleep of nap, and step c.
func (w *workflowApp) sleepFlow(nap time.Duration) workflowclient.Workflow {
	return func(c *workflowclient.Context, _ jsontext.Value) (any, error) {
		if _, err := w.app.EffectStep(c, "a"); err != nil {
			return nil, err
		}
		if err := SleepStep(c, "nap", nap); err != nil {
			return nil, err
		}
		if err := w.gate.at(c.Context(), "c"); err != nil {
			return nil, err
		}
		if _, err := w.app.EffectStep(c, "c"); err != nil {
			return nil, err
		}
		return map[string]any{"done": true}, nil
	}
}

// startWorkflowStack starts the default processes (api, engine-1, engine-2), watches every run of shapes, and
// serves flows by slug under code version v1.
func startWorkflowStack(t *testing.T, ctx context.Context, cfg Config, shapes map[string]WorkflowShape,
	flows func(w *workflowApp) []WorkflowSpec,
) (*Stack, *workflowApp) {
	t.Helper()
	s := Start(t, cfg)
	s.WatchWorkflows(t, shapes)
	w := &workflowApp{}
	app, err := s.StartWorkflowApp(ctx, "v1", flows(w)...)
	require.NoError(t, err)
	w.app = app
	return s, w
}

// killAt arms point on p, restarts p with it, and runs fire, which must make p reach the point. It waits for p
// to kill itself there, then starts p again unarmed. The processes in hold are paused meanwhile, so the run
// cannot go to one of them.
func killAt(t *testing.T, ctx context.Context, p *Process, point crashpoint.Point, hold []*Process, fire func()) {
	t.Helper()
	for _, h := range hold {
		require.NoError(t, h.Pause())
	}
	p.SetEnv(crashpoint.EnvVar, string(point))
	require.NoError(t, p.Restart(ctx))
	p.UnsetEnv(crashpoint.EnvVar)
	fire()
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	require.NoError(t, waitExit(wctx, p), "the process did not reach %s", point)
	require.True(t, p.SelfKilled(), "%s exited without its kill point %s", p.Name(), point)
	for _, h := range hold {
		require.NoError(t, h.Resume())
	}
	require.NoError(t, p.Start(ctx))
}

// killDown SIGKILLs every process at once and leaves them down, unlike KillAll, which starts them again.
func killDown(t *testing.T, procs ...*Process) {
	t.Helper()
	for _, p := range procs {
		_, err := p.signal(syscall.SIGKILL)
		require.NoError(t, err)
	}
	for _, p := range procs {
		require.NoError(t, p.Kill())
	}
}

// journalByName reads a run's journal by step name.
func journalByName(t *testing.T, ctx context.Context, s *Stack, runID string) map[string]WorkflowStep {
	t.Helper()
	rows, err := s.WorkflowJournal(ctx, runID)
	require.NoError(t, err)
	out := make(map[string]WorkflowStep, len(rows))
	for _, r := range rows {
		_, dup := out[r.Name]
		require.False(t, dup, "two journal rows of step %s in run %s", r.Name, runID)
		out[r.Name] = r
	}
	return out
}

// assertSavedOnce checks that every step of a completed run is saved once and made its effect once.
func assertSavedOnce(t *testing.T, ctx context.Context, s *Stack, app *WorkflowApp, runID string, effects []string) {
	t.Helper()
	journal := journalByName(t, ctx, s, runID)
	for _, name := range effects {
		row, ok := journal[name]
		if assert.True(t, ok, "step %s is not in the journal of %s", name, runID) {
			assert.Equal(t, "completed", row.State, "step %s", name)
			assert.JSONEq(t, `{"step":"`+name+`"}`, row.Result, "step %s keeps its first result", name)
		}
	}
	for key, n := range app.Effects() {
		assert.Equal(t, 1, n, "step key %s made its effect %d times", key, n)
	}
}

// waitCompleted waits for a run to end and requires it completed.
func waitCompleted(t *testing.T, ctx context.Context, s *Stack, runID string) {
	t.Helper()
	wctx, cancel := context.WithTimeout(ctx, recoveryBound)
	defer cancel()
	state, err := s.WaitWorkflowRun(wctx, runID, "completed", "failed", "dead_letter", "canceled", "timed_out")
	require.NoError(t, err, "%s", s.describeWorkflowRun(ctx, runID))
	require.Equal(t, "completed", state, "%s", s.describeWorkflowRun(ctx, runID))
}

// stepRunsOf is how often the step functions of a run ran, by name. A key names one step of one run.
func stepRunsOf(t *testing.T, w *workflowApp, keys map[string]string) map[string]int {
	t.Helper()
	runs := w.app.StepRuns()
	out := make(map[string]int, len(keys))
	for name, key := range keys {
		out[name] = runs[key]
	}
	return out
}

// TestWorkflowKillPoints kills one process at each kill point of a workflow call and the save of its steps, with
// the processes that could take the run over paused, and checks what the next owner does.
func TestWorkflowKillPoints(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()
	s, w := startWorkflowStack(t, ctx, Config{}, map[string]WorkflowShape{"steps": workflowSteps, "sleep": workflowSleep},
		func(w *workflowApp) []WorkflowSpec {
			return []WorkflowSpec{{Slug: "steps", Code: w.stepsFlow(workflowSteps)}, {Slug: "sleep", Code: w.sleepFlow(2 * time.Second)}}
		})
	api, engine1, engine2 := s.Process(apiName), s.Process("engine-1"), s.Process("engine-2")

	t.Run("WFL-223 the engine is killed before the call: the call goes out once after failover", func(t *testing.T) {
		var run string
		killAt(t, ctx, engine1, crashpoint.WorkflowBeforeCall, []*Process{engine2}, func() {
			var err error
			run, err = w.app.Trigger(ctx, "steps", "before-call", nil)
			require.NoError(t, err)
		})
		waitCompleted(t, ctx, s, run)
		calls := w.app.CallsOf(run)
		require.Len(t, calls, 1, "the killed engine sent no call, and the next owner sent one")
		assertSavedOnce(t, ctx, s, w.app, run, workflowSteps.Steps)
		for key, n := range w.app.StepRuns() {
			assert.Equal(t, 1, n, "step key %s ran %d times", key, n)
		}
	})

	t.Run("WFL-221 the engine is killed after the journal write and before the next call: the next owner goes on", func(t *testing.T) {
		before := w.app.StepRuns()
		var run string
		killAt(t, ctx, engine1, crashpoint.WorkflowAfterAnswer, []*Process{engine2}, func() {
			var err error
			run, err = w.app.Trigger(ctx, "sleep", "after-answer", nil)
			require.NoError(t, err)
		})
		journal := journalByName(t, ctx, s, run)
		require.Contains(t, journal, "a", "the killed call saved step a")
		waitCompleted(t, ctx, s, run)
		assertSavedOnce(t, ctx, s, w.app, run, []string{"a", "c"})
		after := w.app.StepRuns()
		for key, n := range after {
			assert.Equal(t, before[key]+min(1, n-before[key]), n, "step key %s ran again after its save", key)
		}
		assert.GreaterOrEqual(t, len(w.app.CallsOf(run)), 2, "the next owner called the run again")
	})

	t.Run("DUR-024 the API is killed after the side effect and before the result is saved: the step is saved once with one key", func(t *testing.T) {
		var run string
		killAt(t, ctx, api, crashpoint.WorkflowBeforeStepSave, nil, func() {
			var err error
			run, err = w.app.Trigger(ctx, "steps", "before-save", nil)
			require.NoError(t, err)
		})
		waitCompleted(t, ctx, s, run)
		assertSavedOnce(t, ctx, s, w.app, run, workflowSteps.Steps)
		journal := journalByName(t, ctx, s, run)
		assert.Len(t, journal, len(workflowSteps.Steps), "one row for each step")
	})

	t.Run("WFL-221 the API is killed after the save committed and before its answer: the save sent again gets the saved row", func(t *testing.T) {
		before := w.app.StepRuns()
		var run string
		killAt(t, ctx, api, crashpoint.WorkflowAfterStepSave, nil, func() {
			var err error
			run, err = w.app.Trigger(ctx, "steps", "after-save", nil)
			require.NoError(t, err)
		})
		waitCompleted(t, ctx, s, run)
		assertSavedOnce(t, ctx, s, w.app, run, workflowSteps.Steps)
		after := w.app.StepRuns()
		ran := 0
		for key, n := range after {
			ran += n - before[key]
		}
		assert.Equal(t, len(workflowSteps.Steps), ran, "no saved step ran again: %v", after)
	})
}
