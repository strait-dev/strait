//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and stop its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	workerv1 "strait/internal/workers/proto/workerv1"
)

// workerAwayBound is how long a deploy of a gateway may keep one of its workers without a stream.
const workerAwayBound = 5 * time.Second

// TestDUR048_RollingDeployOfEveryGateway replaces the processes that hold the streams, one after the
// other and twice each, while the engine sends runs without a break.
func TestDUR048_RollingDeployOfEveryGateway(t *testing.T) {
	for _, tc := range []struct {
		name      string
		processes func(n int) ([]ProcessSpec, []string, error)
	}{
		{"DUR-048 WRK-112 gateways", GatewayProcesses},
		{"DUR-048 WRK-112 all processes", InProcessGateways},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const (
				deploys = 2
				workers = 6
			)
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(6*time.Minute))
			defer cancel()
			g := startGatewayStack(ctx, t, tc.processes, 2)
			gateways := []*Process{g.Process("gateway-1"), g.Process("gateway-2")}

			clients := make([]*WorkerClient, workers)
			for i := range clients {
				// Each worker tries the gateways in turn, as a load balancer does it for the worker.
				addrs := []string{g.addrs[i%2], g.addrs[(i+1)%2]}
				clients[i] = g.worker(ctx, t, fmt.Sprintf("rolled-%d", i+1), addrs, func(c *WorkerClientConfig) {
					c.Slots, c.Work = 4, 200*time.Millisecond
				})
			}
			load := g.StartLoad(ctx, LoadConfig{JobID: g.jobID, Rate: 20})
			require.NoError(t, sleepCtx(ctx, 2*time.Second))
			for range deploys {
				replaced, err := g.Roll(ctx, RollConfig{Pause: 2 * time.Second}, gateways...)
				require.NoError(t, err)
				for _, r := range replaced {
					t.Logf("%s: stopped in %s, away for %s", r.Process.Name(), r.Drained.Round(time.Millisecond), r.Away.Round(time.Millisecond))
					assert.Zero(t, r.ExitCode)
					assert.Less(t, r.Drained, 5*time.Second, "the calls take 200 ms, and the grace is no wait")
				}
				require.NoError(t, sleepCtx(ctx, 2*time.Second))
			}
			accepted, failed := load.Stop()
			rep, err := g.WaitFinished(ctx, accepted, recoveryBound)
			require.NoError(t, err)
			t.Logf("runs: %s", rep)

			assert.Empty(t, failed)
			assert.Zero(t, rep.Lost(), rep.String())
			assert.Empty(t, rep.NotCompleted, rep.String())
			assert.Equal(t, 1, rep.MaxAttempt, "a run was tried again, though every call fits in the grace")
			for _, runID := range accepted {
				assert.Len(t, tasksFor(runID, clients...), 1, "tasks of run %s", runID)
			}

			var longest time.Duration
			moves := 0
			for _, w := range clients {
				streams := w.StreamLog()
				for i, s := range streams[:len(streams)-1] {
					moves++
					assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_DRAINING, s.Code, "worker %s", w.cfg.WorkerID)
					longest = max(longest, streams[i+1].Connected.Sub(s.Ended))
				}
				assert.Zero(t, streams[len(streams)-1].Ended, "worker %s is connected", w.cfg.WorkerID)
				assert.Len(t, w.Notices(), len(streams)-1, "each drain is announced once")
			}
			t.Logf("%d moves of %d workers, the longest without a stream %s", moves, workers, longest.Round(time.Millisecond))
			// The first stop moves half of the workers, and each one after it moves all of them.
			assert.Equal(t, workers/2+(2*deploys-1)*workers, moves)
			assert.Less(t, longest, workerAwayBound)
		})
	}
}

// TestWRK113_WorkersThatShutDown restarts every worker in turn while the gateways stay up.
func TestWRK113_WorkersThatShutDown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, GatewayProcesses, 2)
	clients := make([]*WorkerClient, 3)
	for i := range clients {
		clients[i] = g.worker(ctx, t, fmt.Sprintf("restarted-%d", i+1), []string{g.addrs[i%2], g.addrs[(i+1)%2]}, func(c *WorkerClientConfig) {
			c.Slots, c.Work = 8, 200*time.Millisecond
		})
	}
	load := g.StartLoad(ctx, LoadConfig{JobID: g.jobID, Rate: 20})
	require.NoError(t, sleepCtx(ctx, time.Second))
	for range 3 {
		for _, w := range clients {
			dctx, dcancel := context.WithTimeout(ctx, 10*time.Second)
			require.NoError(t, w.Drain(dctx))
			require.NoError(t, w.WaitStreams(dctx, w.Streams()+1))
			dcancel()
			require.NoError(t, sleepCtx(ctx, 300*time.Millisecond))
		}
	}
	accepted, failed := load.Stop()
	rep, err := g.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("runs: %s", rep)

	t.Run("WRK-112 WRK-113 no attempt fails while every worker restarts", func(t *testing.T) {
		assert.Empty(t, failed)
		assert.Zero(t, rep.Lost(), rep.String())
		assert.Empty(t, rep.NotCompleted, rep.String())
		assert.Equal(t, 1, rep.MaxAttempt)
		for _, runID := range accepted {
			assert.Len(t, tasksFor(runID, clients...), 1, "tasks of run %s", runID)
		}
		for _, w := range clients {
			assert.Equal(t, 4, w.Streams())
			assert.Empty(t, w.Notices())
		}
	})
}

// TestWRK119_RetryAfterADrainKeepsTheKey stops a gateway whose worker does not finish in the grace.
func TestWRK119_RetryAfterADrainKeepsTheKey(t *testing.T) {
	const (
		grace = 2 * time.Second
		calls = 4
	)
	for _, tc := range []struct {
		name      string
		processes func(n int) ([]ProcessSpec, []string, error)
	}{
		{"WRK-110 WRK-119 gateways", GatewayProcesses},
		{"WRK-110 WRK-119 all processes", InProcessGateways},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
			defer cancel()
			g := startGatewayStack(ctx, t, func(n int) ([]ProcessSpec, []string, error) {
				specs, addrs, err := tc.processes(n)
				for i := range specs {
					if specs[i].Env != nil {
						specs[i].Env["WORKER_DRAIN_TIMEOUT"] = grace.String()
					}
				}
				return specs, addrs, err
			}, 2)
			w := g.worker(ctx, t, "slow", g.addrs, func(c *WorkerClientConfig) { c.Slots = calls })
			w.Hold()
			runs := map[string]string{}
			for i := range calls {
				key := fmt.Sprintf("held-in-a-drain-%d", i)
				runID, err := g.TriggerRun(ctx, g.jobID, key)
				require.NoError(t, err)
				runs[key] = runID
			}
			_, err := w.WaitTasks(ctx, calls)
			require.NoError(t, err)

			replaced, err := g.Roll(ctx, RollConfig{Grace: 20 * time.Second}, g.Process("gateway-1"))
			require.NoError(t, err)
			t.Logf("stopped in %s", replaced[0].Drained.Round(time.Millisecond))
			assert.Zero(t, replaced[0].ExitCode)
			assert.GreaterOrEqual(t, replaced[0].Drained, grace, "the calls have the whole grace")
			assert.Less(t, replaced[0].Drained, grace+8*time.Second)

			wctx, wcancel := context.WithTimeout(ctx, recoveryBound)
			defer wcancel()
			_, err = w.WaitTasks(wctx, 2*calls)
			require.NoError(t, err, "the runs did not reach the worker again")
			w.Release()
			for _, runID := range runs {
				requireRunCompleted(ctx, t, g, runID)
				tasks := tasksFor(runID, w)
				if !assert.Len(t, tasks, 2, "one try before the drain and one after it") {
					continue
				}
				assert.NotEmpty(t, tasks[0].IdempotencyKey)
				assert.Equal(t, tasks[0].IdempotencyKey, tasks[1].IdempotencyKey)
				assert.Equal(t, g.addrs[0], tasks[0].Gateway)
				assert.Equal(t, g.addrs[1], tasks[1].Gateway)
				assert.Equal(t, 1, answered(tasks))
				snap, err := readRunSnapshot(ctx, g.Stack, runID)
				require.NoError(t, err)
				assert.Equal(t, string(domain.RunStateCompleted), snap.Status)
				assert.LessOrEqual(t, snap.Attempt, 2)
				requireNoOpenTask(ctx, t, g, runID)
			}
			assert.Equal(t, workerv1.ErrorCode_ERROR_CODE_DRAINING, w.StreamLog()[0].Code)
		})
	}
}
