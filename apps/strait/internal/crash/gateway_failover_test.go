//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	// gatewayLoadRate is the trigger load of the failover, in runs a second.
	gatewayLoadRate = 30
	// gatewayLoadFor is how long it runs before the kill of the primary and after the failover.
	gatewayLoadFor = 8 * time.Second
)

// TestGatewayReplicaFailover is the failover of the database under a split deployment: workers on two
// gateways run the jobs of one engine, the primary dies, and its synchronous standby is promoted.
func TestGatewayReplicaFailover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	specs, addrs, err := GatewayProcesses(2)
	require.NoError(t, err)
	s, pair := StartOnPair(t, Config{Processes: specs}, PairConfig{})
	g := gatewayStack{Stack: s, addrs: addrs}
	g.apiKey, err = s.CreateAPIKey(ctx, "crash-worker", []string{WorkerScope})
	require.NoError(t, err)
	g.jobID, err = s.CreateJobWith(ctx, JobSpec{Name: "worker-failover", TimeoutSecs: 60}, JobOptions{
		Fields: map[string]any{"execution_mode": "worker", "queue_name": workerQueue},
	})
	require.NoError(t, err)

	// One worker of each gateway works through the failover on the run it got before the others came.
	acknowledged := map[string]string{}
	holding := make([]*WorkerClient, len(addrs))
	for i, addr := range addrs {
		holding[i] = g.worker(ctx, t, fmt.Sprintf("holding-%d", i), []string{addr}, nil)
		holding[i].Hold()
	}
	addTo(acknowledged, g.triggerRuns(ctx, t, "held", len(holding)))
	workers := slices.Clone(holding)
	// A run the API sends before its view of the fleet has a holding worker is queued again, and goes to
	// whichever worker has room then: every holding worker has its run before any busy worker connects.
	for i := range addrs {
		waitNewTasks(ctx, t, holding[i], 0, 1)
	}
	for i, addr := range addrs {
		workers = append(workers, g.worker(ctx, t, fmt.Sprintf("busy-%d", i), []string{addr}, func(c *WorkerClientConfig) { c.Slots = 16 }))
	}

	frequent, _ := singletonLocks()
	load := s.StartLoad(ctx, LoadConfig{JobID: g.jobID, Rate: gatewayLoadRate, Concurrency: replicaLoadInFlight})
	require.NoError(t, sleepCtx(ctx, gatewayLoadFor))

	killed := time.Now()
	require.NoError(t, pair.KillPrimary(ctx))
	dead := time.Now()
	bound, cancelBound := context.WithDeadline(ctx, killed.Add(failoverBound))
	defer cancelBound()
	var trigger, claim time.Duration
	var leaders map[string]time.Duration
	_, err = tick.RunAll(ctx, tick.NoLimit, func(ctx context.Context, measures *tick.Group) (tick.None, error) {
		measures.Go("first trigger", func(context.Context) (tick.None, error) {
			at, err := firstTrigger(bound, s, g.jobID, acknowledged)
			trigger = at.Sub(killed)
			return tick.None{}, err
		})
		require.NoError(t, sleepCtx(ctx, time.Until(killed.Add(replicaPromoteAfter))))
		require.NoError(t, pair.PromoteStandby(ctx))
		measures.Go("first claim", func(context.Context) (tick.None, error) {
			at, err := firstDelivery(bound, g, dead)
			claim = at.Sub(killed)
			return tick.None{}, err
		})
		measures.Go("lock holders", func(context.Context) (tick.None, error) {
			var err error
			leaders, err = lockHolders(ctx, pair.standbyHost, frequent, killed, failoverBound)
			return tick.None{}, err
		})
		return tick.None{}, nil
	})
	require.NoError(t, err, "no work within %s of the kill\n%s", failoverBound, s.DescribeDatabase(ctx))
	for _, w := range holding {
		w.Release()
	}
	require.NoError(t, sleepCtx(ctx, gatewayLoadFor))
	accepted, failed := load.Stop()
	maps.Copy(acknowledged, accepted)
	t.Logf("replica failover with gateways: first trigger %s, first delivery to a worker %s after the kill; %d runs acknowledged",
		trigger.Round(time.Millisecond), claim.Round(time.Millisecond), len(acknowledged))

	// A run whose completion the dying primary refused ends with the stored answer, 30 to 40 s later.
	t.Run("DUR-444 a replica failover loses no acknowledged run of a worker and repeats none beyond its key", func(t *testing.T) {
		require.Greater(t, len(acknowledged), gatewayLoadRate*int(gatewayLoadFor.Seconds()), "the load triggered too few runs")
		assert.Empty(t, failed, "trigger keys that never got a run")
		g.checkWorkerRuns(ctx, t, acknowledged, workers...)
	})

	t.Run("DUR-444 workers get runs again within the failover bound, on the streams they had", func(t *testing.T) {
		assert.GreaterOrEqual(t, claim, replicaPromoteAfter, "a run was delivered with no primary")
		checkBar(t, "DUR-444", max(trigger, claim), failoverBound, "from the kill to the first trigger and delivery")
		assert.Empty(t, missing(frequent, leaders), "singletons with no holder %s after the kill", failoverBound)
		for _, p := range s.Processes() {
			assert.Equal(t, 1, p.Starts(), "%s restarted", p.Name())
			assert.True(t, p.Running(), "%s exited", p.Name())
		}
		for i, w := range workers {
			assert.Equal(t, 1, w.Streams(), "worker %d lost its stream", i)
		}
	})
}

// firstDelivery waits for the first task a gateway claimed after dead.
func firstDelivery(ctx context.Context, g gatewayStack, dead time.Time) (time.Time, error) {
	var at *time.Time
	for {
		err := g.DB.QueryRow(ctx, `SELECT min(delivered_at) FROM worker_tasks WHERE project_id = $1 AND delivered_at > $2`,
			g.ProjectID(), dead).Scan(&at)
		if err == nil && at != nil {
			return *at, nil
		}
		if serr := sleepCtx(ctx, 20*time.Millisecond); serr != nil {
			return time.Time{}, fmt.Errorf("no task was delivered: %w (last error %w)", serr, err)
		}
	}
}
