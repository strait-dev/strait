//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/workflowclient"
)

// bareWorkflowApp is the ledger a worker-mode workflow reports its effects to: the step functions of
// WorkflowApp, with no HTTP server of their own, because the worker's stream carries the calls.
func bareWorkflowApp(s *Stack, codeVersion string) *WorkflowApp {
	return &WorkflowApp{
		stack: s, codeVersion: codeVersion, ids: map[string]string{}, runs: map[string]int{}, effects: map[string]int{},
		results: map[string]string{}, answered: map[string]int{}, keys: map[string]map[string]string{},
	}
}

// TestWorkflowGatewayKill runs a three-step workflow on a worker that is connected to a gateway, and kills that
// gateway while a step is on the worker: once between two steps, and once after the step made its effect and
// before it was saved. The engine and the other gateway live. Every run completes with the journal and the
// output of a run with no kill, the journal took each step once, and no step made its effect twice.
func TestWorkflowGatewayKill(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, roomyGateways, 2)
	clock := newKillClock(t)
	key, err := g.CreateAPIKey(ctx, "crash-workflow-worker", []string{WorkerScope, domain.PermissionWorkflowsWrite})
	require.NoError(t, err)

	w := &workflowApp{app: bareWorkflowApp(g.Stack, "v1")}
	worker := StartWorkflowWorker(ctx, WorkflowWorkerConfig{
		Addrs: g.addrs, APIKey: key, WorkerID: "workflow-worker", Queue: workerQueue, CodeVersion: "v1",
		Workflows:      map[string]workflowclient.Workflow{"steps": w.stepsFlow(workflowSteps)},
		DuplicateSaves: true,
	})
	t.Cleanup(worker.Stop)
	rctx, rcancel := context.WithTimeout(ctx, 30*time.Second)
	defer rcancel()
	workflowID, err := worker.WaitRegistered(rctx, "steps")
	require.NoError(t, err)
	gateways := map[string]*Process{g.addrs[0]: g.Process("gateway-1"), g.addrs[1]: g.Process("gateway-2")}

	base, err := g.TriggerWorkflow(ctx, workflowID, "no-kill", nil)
	require.NoError(t, err)
	waitCompleted(t, ctx, g.Stack, base)
	baseJournal := journalByName(t, ctx, g.Stack, base)
	baseOutput := runOutput(t, ctx, g.Stack, base)
	require.Len(t, baseJournal, len(workflowSteps.Steps))
	require.NotEmpty(t, baseOutput)
	assert.Len(t, worker.CallsOf(base), 1)

	// Where in step b the call is when the gateway dies, and whether the worker still has the call when it
	// connects again: a call it gave up is called again, a call it kept is answered.
	type kill struct {
		gate    string
		abandon bool
	}
	kills := []kill{{"b", false}, {"effect:b", false}, {"b", true}, {"effect:b", true}}
	replayed, accepted := 0, 0
	runs := map[string]string{}
	for round := range gatewayRounds {
		k := kills[round%len(kills)]
		gate := k.gate
		worker.AbandonOnReconnect(k.abandon)
		victim := gateways[worker.Gateway()]
		require.NotNil(t, victim, "the worker is on no known gateway: %s", worker.Gateway())
		reached, release := w.gate.hold(gate)
		run, err := g.TriggerWorkflow(ctx, workflowID, fmt.Sprintf("kill-%d", round), nil)
		require.NoError(t, err)
		runs[run] = fmt.Sprintf("%s, abandoned: %t", gate, k.abandon)
		waitReached(t, ctx, reached)
		require.NoError(t, sleepCtx(ctx, clock.upTo(300*time.Millisecond)))
		require.NoError(t, victim.Kill())
		release()
		require.NoError(t, victim.Start(ctx))
		waitCompleted(t, ctx, g.Stack, run)

		if calls := len(worker.CallsOf(run)); calls > 1 {
			replayed++
			assert.True(t, k.abandon, "run %s was called %d times although the worker kept its call", run, calls)
		} else {
			accepted++
		}
	}
	t.Logf("%d kills: %d runs were called again, %d were answered by the call the kill found", gatewayRounds, replayed, accepted)

	t.Run("WFL-224 DUR-042 a gateway killed while a workflow step is on a worker: the journal has one entry per step, saved once", func(t *testing.T) {
		for run, gate := range runs {
			journal, err := g.WorkflowJournal(ctx, run)
			require.NoError(t, err)
			require.Len(t, journal, len(workflowSteps.Steps), "journal of %s (killed at %s)", run, gate)
			byName := journalByName(t, ctx, g.Stack, run)
			for name, row := range baseJournal {
				assert.Equal(t, "completed", byName[name].State, "step %s of %s", name, run)
				assert.Equal(t, row.Result, byName[name].Result, "step %s of %s", name, run)
			}
			assert.JSONEq(t, baseOutput, runOutput(t, ctx, g.Stack, run), "output of %s", run)

			// Every save went out twice, so each step has at least one answer that is not its first.
			fresh, again := map[string]int{}, map[string]int{}
			for _, s := range worker.SavesOf(run) {
				if s.Fresh {
					fresh[s.Step]++
				} else {
					again[s.Step]++
				}
			}
			for _, name := range workflowSteps.Steps {
				assert.Equal(t, 1, fresh[name], "journal of %s took step %s %d times (killed at %s)", run, name, fresh[name], gate)
				assert.GreaterOrEqual(t, again[name], 1, "no answer of %s to a second copy of the save of step %s", run, name)
			}
			assertEachStepOnce(t, w, run, workflowSteps.Steps, 2)
		}
	})

	t.Run("DUR-042 the worker moved to a live gateway after each kill", func(t *testing.T) {
		assert.GreaterOrEqual(t, worker.Streams(), 1+gatewayRounds, "streams of the worker")
		for _, c := range worker.Calls() {
			assert.NotEmpty(t, c.Gateway)
		}
	})
}
