//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
)

// TestGatewayAndEngineKills_DUR049 kills the only engine of a deployment together with its only gateway, at
// every step of a run's way to its worker and back.
func TestGatewayAndEngineKills_DUR049(t *testing.T) {
	onOneGateway(t, gatewayStack.killGatewayAndEngine)
}

// TestGatewayOutlivesItsEngine_DUR443 kills the only engine alone, so a worker's answer can arrive at its
// gateway with no engine alive.
func TestGatewayOutlivesItsEngine_DUR443(t *testing.T) { onOneGateway(t, gatewayStack.killEngine) }

// onOneGateway runs scenario on an api, an engine, a gateway and a worker connected to it.
func onOneGateway(t *testing.T, scenario func(gatewayStack, context.Context, *testing.T, killClock, *WorkerClient)) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, quickAnswerGateways, 1)
	// More slots than the runs of a round: the task of a dead engine keeps its slot until the sweep
	// closes it.
	w := g.worker(ctx, t, "returning", g.addrs, func(c *WorkerClientConfig) { c.Slots = 16 })
	scenario(g, ctx, t, newKillClock(t), w)
}

// killWithWork gives w two tasks, runs kill, and returns the runs. With holds the worker answers only
// once kill returned, and without it at about the same moment.
func (g gatewayStack) killWithWork(ctx context.Context, t *testing.T, clock killClock, w *WorkerClient, key string, holds bool, kill func()) map[string]string {
	t.Helper()
	const runsPerKill = 2
	w.Hold()
	seen := len(w.Tasks())
	runs := g.triggerRuns(ctx, t, key, runsPerKill)
	waitNewTasks(ctx, t, w, seen, runsPerKill)
	require.NoError(t, sleepCtx(ctx, clock.upTo(300*time.Millisecond)))
	answer, wait := clock.upTo(answerRace), clock.upTo(answerRace)
	var answers conc.WaitGroup
	if !holds {
		answers.Go(func() {
			_ = sleepCtx(ctx, answer)
			w.Release()
		})
	}
	require.NoError(t, sleepCtx(ctx, wait))
	kill()
	answers.Wait()
	w.Release()
	return runs
}

// killGatewayAndEngine kills both at once and starts them again, the engine first in one round and
// the gateway first in the next.
func (g gatewayStack) killGatewayAndEngine(ctx context.Context, t *testing.T, clock killClock, w *WorkerClient) {
	t.Helper()
	engine, gateway := g.Process("engine"), g.Process("gateway-1")
	points := []struct {
		at     crashpoint.Point
		victim *Process
	}{
		{crashpoint.WorkersAfterTaskRow, engine},
		{crashpoint.WorkersAfterDeliveryClaim, gateway},
		{crashpoint.WorkersAfterSend, gateway},
		{crashpoint.WorkersAfterResultRow, gateway},
	}
	accepted := map[string]string{}
	for round := range gatewayRounds {
		order := []*Process{engine, gateway}
		if round%2 == 1 {
			order = []*Process{gateway, engine}
		}
		key := fmt.Sprintf("both-%d", round)
		var runs map[string]string
		// The first rounds kill at each point, in both start orders.
		if i := round / 2; i < len(points) {
			p := points[i]
			streams := w.Streams()
			require.NoError(t, p.victim.Kill())
			startArmed(ctx, t, p.victim, p.at)
			if p.victim == gateway {
				wctx, cancel := context.WithTimeout(ctx, recoveryBound)
				err := w.WaitStreams(wctx, streams+1)
				cancel()
				require.NoError(t, err, "the worker did not reconnect")
			}
			runs = g.triggerRuns(ctx, t, key, 1)
			requireKilledAtPoint(ctx, t, p.victim)
			require.NoError(t, KillAll(ctx, order))
		} else {
			runs = g.killWithWork(ctx, t, clock, w, key, round%4 < 2, func() { require.NoError(t, KillAll(ctx, order)) })
		}
		addTo(accepted, runs)
		g.requireCompleted(ctx, t, runs)
	}

	t.Run("DUR-049 a run finishes after its gateway and its engine died together, whichever starts first", func(t *testing.T) {
		g.checkWorkerRuns(ctx, t, accepted, w)
	})
}

// killEngine kills the engine while the worker and its gateway go on, so that answers arrive with no
// engine alive, and between the engine's read of an answer and its move of the run.
func (g gatewayStack) killEngine(ctx context.Context, t *testing.T, clock killClock, w *WorkerClient) {
	t.Helper()
	engine := g.Process("engine")
	streams := w.Streams()
	accepted := map[string]string{}
	for round := range gatewayRounds {
		key := fmt.Sprintf("engine-%d", round)
		var runs map[string]string
		if round%5 == 0 {
			require.NoError(t, engine.Kill())
			startArmed(ctx, t, engine, crashpoint.WorkerBeforeComplete)
			runs = g.triggerRuns(ctx, t, key, 1)
			requireKilledAtPoint(ctx, t, engine)
		} else {
			runs = g.killWithWork(ctx, t, clock, w, key, round%2 == 0, func() { require.NoError(t, engine.Kill()) })
		}
		addTo(accepted, runs)
		require.NoError(t, engine.Start(ctx))
		g.requireCompleted(ctx, t, runs)
	}
	t.Run("DUR-443 a run whose engine died around its worker's answer ends with that answer", func(t *testing.T) {
		g.checkWorkerRuns(ctx, t, accepted, w)
		for runID, attempt := range g.attemptsOf(ctx, t, accepted) {
			assert.Equal(t, 1, attempt, "run %s was given out again although its worker answered", runID)
		}
		assert.Equal(t, streams, w.Streams(), "the worker lost its stream although its gateway lived")
	})
}
