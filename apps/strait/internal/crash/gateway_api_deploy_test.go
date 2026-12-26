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
)

// TestWRK118_APIDeployLeavesStreamsOpen replaces every api process, ten times, while workers
// of two gateways run the runs that the api accepts.
func TestWRK118_APIDeployLeavesStreamsOpen(t *testing.T) {
	const (
		deploys = 10
		workers = 4
		slots   = 4
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, func(n int) ([]ProcessSpec, []string, error) {
		specs, addrs, err := GatewayProcesses(n)
		second := ProcessSpec{Name: "api-2", Mode: ModeAPI, Env: map[string]string{"DB_MAX_CONNS": "10"}}
		return append(specs, second), addrs, err
	}, 2)
	apis := []*Process{g.Process(apiName), g.Process("api-2")}
	gateways := []*Process{g.Process("gateway-1"), g.Process("gateway-2")}

	// Half the workers are on each gateway.
	clients := make([]*WorkerClient, 0, workers)
	for i := range workers {
		own := g.addrs[i%len(g.addrs)]
		clients = append(clients, g.worker(ctx, t, fmt.Sprintf("worker-%d", i+1), []string{own}, func(c *WorkerClientConfig) { c.Slots = slots }))
	}
	load := g.StartLoad(ctx, LoadConfig{JobID: g.jobID, Rate: 20})
	require.NoError(t, sleepCtx(ctx, 2*time.Second))

	streamsOpen := func(context.Context, *Process) error {
		for _, w := range clients {
			if n := w.Streams(); n != 1 {
				return fmt.Errorf("worker %s is on stream %d", w.cfg.WorkerID, n)
			}
		}
		return nil
	}
	for range deploys {
		replaced, err := g.Roll(ctx, RollConfig{Pause: 500 * time.Millisecond, Replaced: streamsOpen}, apis...)
		require.NoError(t, err)
		for _, r := range replaced {
			t.Logf("%s: stopped in %s, away for %s", r.Process.Name(), r.Drained.Round(time.Millisecond), r.Away.Round(time.Millisecond))
		}
	}
	accepted, failed := load.Stop()

	// With every task held, as many runs as there are slots need every worker.
	before := make([]int, workers)
	for i, w := range clients {
		w.Hold()
		before[i] = len(w.Tasks())
	}
	for i := range workers * slots {
		key := fmt.Sprintf("after-deploy-%d", i)
		runID, err := g.TriggerRun(ctx, g.jobID, key)
		require.NoError(t, err)
		accepted[key] = runID
	}
	wctx, wcancel := context.WithTimeout(ctx, recoveryBound)
	defer wcancel()
	for i, w := range clients {
		_, err := w.WaitTasks(wctx, before[i]+slots)
		require.NoError(t, err, "the stream of worker-%d carries no tasks after the deploy", i+1)
	}
	for _, w := range clients {
		w.Release()
	}
	rep, err := g.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("runs: %s", rep)

	t.Run("WRK-118 a rolling deploy of api leaves every worker stream open", func(t *testing.T) {
		for _, p := range apis {
			require.Equal(t, 1+deploys, p.Starts(), "%s was not replaced", p.Name())
		}
		for _, p := range gateways {
			require.Equal(t, 1, p.Starts(), "%s was replaced", p.Name())
		}
		require.NoError(t, streamsOpen(ctx, nil))
		var active int
		require.NoError(t, g.DB.QueryRow(ctx,
			`SELECT count(*) FROM workers WHERE project_id = $1 AND status = 'active'`, g.ProjectID()).Scan(&active))
		assert.Equal(t, workers, active)
	})

	t.Run("WRK-118 no run that the api accepted is lost or given to a worker twice", func(t *testing.T) {
		assert.Empty(t, failed)
		assert.Zero(t, rep.Lost(), rep.String())
		assert.Empty(t, rep.NotCompleted, rep.String())
		assert.Equal(t, 1, rep.MaxAttempt, "a run was tried again")
		for _, runID := range accepted {
			assert.Len(t, tasksFor(runID, clients...), 1, "tasks of run %s", runID)
		}
	})
}
