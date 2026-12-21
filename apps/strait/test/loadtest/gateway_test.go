//go:build loadtest && integration

package loadtest

import (
	"context"
	"fmt"
	"maps"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	fleet "strait/internal/loadtest"
	"strait/internal/testutil/tasks"
)

// The bounds of LOAD-026.
const (
	// gatewayDispatchP99 is from the assignment's row to the message in the worker's hands.
	gatewayDispatchP99 = 250 * time.Millisecond
	// gatewayHeartbeatLag is from a worker's send to the heartbeat in the database. A worker whose
	// stored lease ends is taken for lost, and the bound leaves most of the 90 s lease unused.
	gatewayHeartbeatLag = 5 * time.Second
	// gatewayShedLine is one trigger in how many may be turned away, the 1 percent of the capacity runs.
	gatewayShedLine = 100
)

const (
	gatewayConnectGrace = 2 * time.Minute
	gatewayDrainTimeout = 2 * time.Minute
	gatewayProbes       = 100
)

// TestGatewayLoad connects a fleet of workers to one gateway, holds them with heartbeats, sends
// them runs and lets them leave. It needs the machine for itself, so it runs only with
// LOADTEST_GATEWAY=1; docs/perf/gateway.md has the settings and the recorded numbers.
func TestGatewayLoad(t *testing.T) {
	if os.Getenv("LOADTEST_GATEWAY") == "" {
		t.Skip("set LOADTEST_GATEWAY=1 to run the gateway load test")
	}
	t.Run("LOAD-026 WRK-162 one gateway holds its workers with heartbeats, dispatch in bound and credits correct", func(t *testing.T) {
		runGatewayLoad(t, gatewayLoadFromEnv(t))
	})
}

func runGatewayLoad(t *testing.T, l gatewayLoad) {
	t.Helper()
	requireStatementStats(t)
	// With the clients here each connection is a file at both ends, in different processes.
	require.NoError(t, fleet.RaiseFileLimit(uint64(2*l.Workers+1_000)))

	result := map[string]any{"load": l, "postgres": postgresSettings(t)}
	// A run that fails still says how far it came.
	defer func() { recordP0Result(t, "load026_gateway_"+strconv.Itoa(l.Workers), result) }()

	stack := startGatewayStack(t, l)
	keys, jobID := stack.seed(t, l)
	cfg := fleet.FleetConfig{
		Addr: stack.gateway.grpc, APIKeys: keys, Queue: gatewayQueue, Workers: l.Workers, StreamsPerConn: l.StreamsPerConn,
		Ramp: l.Ramp, Heartbeat: l.Heartbeat, Slots: int32(l.Slots), Work: l.Work, ProbeEvery: max(l.Workers/gatewayProbes, 1),
	}
	controller := startGatewayFleet(t, l, stack.dir)

	connectGatewayFleet(t, stack, controller, l, cfg, result)
	held := holdGatewayFleet(t, stack, controller, cfg, jobID, l, result)
	drainGatewayFleet(t, stack, controller, jobID, held, result)
	assertGatewayBounds(t, l, controller.Total(), held)
	result["credits"] = assertGatewayCredits(t, jobID, l, controller.Total())
}

// gatewayCredits is what WRK-162's credit check found.
type gatewayCredits struct {
	Slots          int32 `json:"slots"`
	MostHeld       int32 `json:"most_held_by_one_worker"`
	OverSlots      int64 `json:"assignments_over_slots"`
	Tasks          int   `json:"tasks"`
	OpenAfterDrain int   `json:"tasks_open_after_drain"`
}

// assertGatewayCredits is the credit check of WRK-162. The workers count the tasks they hold: no
// assignment reached a worker whose slots were all taken, so no credit was handed out twice. The
// database's worker_tasks hold no task still open after the drain, so no credit was lost.
func assertGatewayCredits(t *testing.T, jobID string, l gatewayLoad, total fleet.FleetReport) gatewayCredits {
	t.Helper()
	credits := gatewayCredits{Slots: int32(l.Slots), MostHeld: total.MostHeld, OverSlots: total.OverSlots}
	require.NoError(t, testEnv.DB.Pool.QueryRow(context.Background(), `
		SELECT count(*), count(*) FILTER (WHERE w.status NOT IN ('completed', 'failed'))
		FROM worker_tasks w JOIN runs r ON r.id = w.run_id WHERE r.definition_id = $1`, jobID).Scan(
		&credits.Tasks, &credits.OpenAfterDrain))
	t.Logf("WRK-162 credits: %d tasks; the most one worker held at once %d of %d slots; assignments over a worker's slots %d; tasks open after the drain %d",
		credits.Tasks, credits.MostHeld, l.Slots, credits.OverSlots, credits.OpenAfterDrain)
	assert.Positive(t, credits.Tasks, "WRK-162: no task was assigned to a worker")
	assert.Zero(t, credits.OverSlots, "WRK-162: an assignment reached a worker that held all its slots")
	assert.LessOrEqual(t, credits.MostHeld, credits.Slots, "WRK-162: a worker held more tasks at once than its slots")
	assert.Zero(t, credits.OpenAfterDrain, "WRK-162: a task is still open after the drain, its credit lost")
	return credits
}

// connectGatewayFleet runs the ramp and records what a connected, idle worker costs.
func connectGatewayFleet(t *testing.T, stack *gatewayStack, c *fleet.FleetController, l gatewayLoad, cfg fleet.FleetConfig, result map[string]any) {
	t.Helper()
	empty := stack.gateway.use(t)
	cpu := readCPU()
	began := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), l.Ramp+gatewayConnectGrace)
	defer cancel()
	err := c.Start(ctx, l.clients(), cfg)
	if err == nil {
		err = c.AwaitOpen(ctx, l.Workers)
	}
	took := time.Since(began)
	total := c.Total()
	connect := map[string]any{
		"open": total.Open, "took_secs": took.Seconds(), "refused": total.Refused, "lost": total.Lost,
		"latency": summarize(total.ConnectTook), "cores": readCPU().since(cpu),
	}
	result["connect"] = connect
	t.Logf("connect: %d of %d workers in %s, refused %v, lost %v, latency %s",
		total.Open, l.Workers, took.Round(time.Second), total.Refused, total.Lost, summarize(total.ConnectTook))
	require.NoErrorf(t, err, "connect %d workers", l.Workers)

	// Two intervals let every worker send heartbeats and the burst of the ramp pass.
	time.Sleep(2 * l.Heartbeat)
	full := stack.gateway.use(t)
	perSocket := perWorker(empty, full, l.Workers)
	result["memory"] = map[string]any{"empty": empty, "connected": full, "per_socket": perSocket}
	t.Logf("memory per socket: rss %.1f KB (heap %.1f KB, stacks %.1f KB), %.1f goroutines",
		perSocket.RSSBytes/1024, perSocket.HeapBytes/1024, perSocket.StackBytes/1024, perSocket.Goroutines)
}

// perWorker is the difference of two readings divided over the workers.
func perWorker(empty, full processUse, workers int) processUse {
	per := func(from, to float64) float64 { return (to - from) / float64(workers) }
	return processUse{
		RSSBytes: per(empty.RSSBytes, full.RSSBytes), HeapBytes: per(empty.HeapBytes, full.HeapBytes),
		StackBytes: per(empty.StackBytes, full.StackBytes), Goroutines: per(empty.Goroutines, full.Goroutines),
		OpenFiles: per(empty.OpenFiles, full.OpenFiles), Streams: per(empty.Streams, full.Streams),
		TCPBytes: per(empty.TCPBytes, full.TCPBytes),
	}
}

// gatewayHeld is what the hold measured.
type gatewayHeld struct {
	load      attackResult
	lags      []fleet.HeartbeatLag
	missing   int
	overdue   time.Duration
	broken    []string
	dispatch  dispatchTimes
	completed int
}

// holdGatewayFleet dispatches runs over the connected fleet and measures it.
func holdGatewayFleet(t *testing.T, stack *gatewayStack, c *fleet.FleetController, cfg fleet.FleetConfig, jobID string, l gatewayLoad, result map[string]any) *gatewayHeld {
	t.Helper()
	held := &gatewayHeld{}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	watch := newHeartbeatWatch(stack.ProjectID, c, cfg)
	var health healthSeries
	readers := tasks.New(t)
	readers.Go(func() { watch.run(ctx) })
	readers.Go(func() { health.run(ctx, stack.gateway) })

	mark, cpu, began := markDatabase(t), readCPU(), time.Now()
	held.load = stack.attackTriggers(t, jobID, p0Load{Name: "gateway", Rate: l.Rate, Duration: l.Hold})
	ended := time.Now()
	result["liveness"] = readLivenessCost(t, mark, ended.Sub(began))
	used := readCPU()
	result["hold_cores"] = used.since(cpu)
	servers := map[string]float64{}
	for _, p := range stack.procs {
		servers[p.mode] = used.cores(p.pid, cpu)
	}
	result["server_cores"] = servers
	top := readTopStatements(t)
	result["top_statements"] = top

	// The last heartbeats of the hold get the time of the bound to arrive.
	time.Sleep(gatewayHeartbeatLag)
	stop()
	readers.Wait()
	require.NoError(t, watch.err)
	require.NoError(t, health.err)

	held.lags, held.missing = watch.probe.Lags(began, ended)
	held.overdue = watch.overdue
	trends := health.trends()
	held.broken = brokenHealthLimits(t, trends)
	received, stored := lagSummaries(held.lags)
	result["heartbeat"] = map[string]any{
		"probed": len(watch.probed), "received": received, "stored": stored, "missing": held.missing,
		"fleet_overdue_ms": ms(held.overdue),
	}
	result["queue_health"] = map[string]any{"trends": trends, "broken": held.broken}
	result["trigger"] = map[string]any{
		"requests": held.load.Requests, "failures": held.load.Failures, "codes": held.load.Codes,
		"api_p50_ms": ms(held.load.APILatency.P50), "api_p99_ms": ms(held.load.APILatency.P99),
	}
	writeGatewayJSON(t, fmt.Sprintf("load026_gateway_%d_series.json", l.Workers), health.values)

	t.Logf("triggers: %d, %d failed %v, api p99 %s", held.load.Requests, held.load.Failures, held.load.Codes, held.load.APILatency.P99)
	t.Logf("heartbeats: received %s; stored %s; missing %d; fleet overdue %s", received, stored, held.missing, held.overdue.Round(time.Millisecond))
	t.Logf("liveness write: %+v", result["liveness"])
	t.Logf("cores during the hold: %v; server by mode %v", result["hold_cores"], servers)
	for _, s := range top {
		t.Logf("statement %8.0f ms total %8d calls %8.2f ms mean %8.1f ms max  %s", s.TotalMS, s.Calls, s.MeanMS, s.MaxMS, s.Query)
	}
	return held
}

func lagSummaries(lags []fleet.HeartbeatLag) (received, stored latencySummary) {
	r, s := make([]time.Duration, len(lags)), make([]time.Duration, len(lags))
	for i, lag := range lags {
		r[i], s[i] = lag.Received, lag.Stored
	}
	return summarize(r), summarize(s)
}

// drainGatewayFleet waits for the runs, lets every worker leave and measures how long the gateway
// takes to clean up behind them.
func drainGatewayFleet(t *testing.T, stack *gatewayStack, c *fleet.FleetController, jobID string, held *gatewayHeld, result map[string]any) {
	t.Helper()
	accepted := len(held.load.Samples)
	began := time.Now()
	held.completed = waitRunCount(t, jobID, "completed", accepted, gatewayDrainTimeout)
	runsDrained := time.Since(began)

	ctx, cancel := context.WithTimeout(t.Context(), gatewayDrainTimeout)
	defer cancel()
	lostBefore := maps.Clone(c.Total().Lost)
	began = time.Now()
	require.NoError(t, c.Stop(ctx))
	left := time.Since(began)
	online := -1
	require.Eventuallyf(t, func() bool {
		return testEnv.DB.Pool.QueryRow(ctx, gatewayMarker+`
			SELECT count(*) FROM workers WHERE project_id = $1 AND status <> 'offline'`, stack.ProjectID).Scan(&online) == nil && online == 0
	}, gatewayDrainTimeout, 200*time.Millisecond, "workers that left are still online")
	offline := time.Since(began)

	total := c.Total()
	held.dispatch = readDispatchTimes(t, stack.ProjectID, total.Assignments)
	dispatch, stages := summarize(held.dispatch.Latencies), readStageTimes(t, stack.ProjectID)
	result["dispatch"] = map[string]any{
		"row_to_worker": dispatch, "stages": stages, "unknown": held.dispatch.Unknown,
		"repeated": held.dispatch.Repeated, "runs": held.dispatch.Runs,
	}
	result["drain"] = map[string]any{
		"runs_accepted": accepted, "runs_completed": held.completed, "runs_secs": runsDrained.Seconds(),
		"streams_closed_secs": left.Seconds(), "workers_offline_secs": offline.Seconds(), "after": stack.gateway.use(t),
	}
	result["fleet"] = map[string]any{
		"heartbeats": total.Heartbeats, "results": total.Results, "connects": total.Connects, "lost": lostBefore,
	}
	t.Logf("dispatch: row to worker %s; unknown %d, repeated %d; %+v", dispatch, held.dispatch.Unknown, held.dispatch.Repeated, stages)
	t.Logf("drain: %d of %d runs completed in %s; streams closed in %s, workers offline in %s",
		held.completed, accepted, runsDrained.Round(time.Millisecond), left.Round(time.Millisecond), offline.Round(time.Millisecond))
}

func assertGatewayBounds(t *testing.T, l gatewayLoad, total fleet.FleetReport, held *gatewayHeld) {
	t.Helper()
	_, stored := lagSummaries(held.lags)
	assert.LessOrEqual(t, stored.P99, gatewayHeartbeatLag, "heartbeat lag p99 of the probed workers")
	assert.LessOrEqual(t, held.overdue, gatewayHeartbeatLag, "how far the oldest heartbeat of the fleet was overdue")
	assert.Zero(t, held.missing, "heartbeats that never reached the database")
	assert.LessOrEqual(t, summarize(held.dispatch.Latencies).P99, gatewayDispatchP99, "dispatch latency p99")

	assert.Empty(t, total.Lost, "streams that ended while the fleet held")
	assert.EqualValues(t, l.Workers, total.Connects, "connects")
	// A trigger that waits too long for a connection is turned away, which a moment of slow disk
	// is enough for. What was turned away must have left no run, which the counts below say.
	assert.LessOrEqual(t, held.load.Failures, (len(held.load.Samples)+held.load.Failures)/gatewayShedLine, "refused triggers: %v", held.load.Codes)
	assert.Equal(t, len(held.load.Samples), held.completed, "every accepted run completes")
	assert.Equal(t, len(held.load.Samples), held.dispatch.Runs, "every accepted run reaches a worker")
	assert.Zero(t, held.dispatch.Repeated, "assignments that arrived twice")
	assert.Zero(t, held.dispatch.Unknown, "assignments with no row")
	assert.Empty(t, held.broken, "queue health")
}
