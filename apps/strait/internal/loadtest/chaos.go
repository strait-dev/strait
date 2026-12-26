//go:build loadtest

package loadtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/leonardomso/tick"

	"strait/internal/publicid"
	"strait/internal/testutil"
)

// ChaosScenario defines a single chaos test.
type ChaosScenario struct {
	Name        string `json:"name"`
	Description string `json:"description"`
}

// ChaosResult captures the outcome of a chaos test. Run counts come from
// Postgres and from the test endpoint's dispatch ledger, not from the trigger
// calls: a refused trigger is backpressure, a lost run is an accepted run that
// never reached a terminal state.
type ChaosResult struct {
	Scenario string `json:"scenario"`
	LoadRate int    `json:"load_rate_per_sec"`
	// InFlight is the number of runs accepted before the fault.
	InFlight int64 `json:"in_flight_at_chaos"`
	// Accepted is the number of triggers the API answered with a run ID.
	Accepted int64 `json:"accepted"`
	// Rejected is the number of triggers that failed; RejectedBy splits them
	// by reason (http_429, http_503, transport, timeout, client_saturated).
	Rejected   int64            `json:"rejected"`
	RejectedBy map[string]int64 `json:"rejected_by,omitempty"`
	// Lost is the number of accepted runs with no row, or not in a terminal
	// state when the settle window ends.
	Lost       int64    `json:"lost"`
	LostRunIDs []string `json:"lost_run_ids,omitempty"`
	// Recovered is the number of accepted runs that reached a terminal state.
	Recovered         int64            `json:"recovered"`
	Completed         int64            `json:"completed"`
	EndedNotCompleted int64            `json:"ended_not_completed"`
	EndedBy           map[string]int64 `json:"ended_by,omitempty"`
	// Repeated is the number of accepted runs the endpoint received more than once.
	Repeated int64 `json:"repeated"`
	// RecoveryTime is the time the chaos action took, from its start to its return.
	RecoveryTime time.Duration `json:"recovery_time"`
	// FaultDuration is the time from the fault starting to the fault clearing.
	FaultDuration           time.Duration `json:"fault_duration"`
	ProgressDuringFault     int64         `json:"progress_during_fault"`
	ProgressAfterClear      bool          `json:"progress_after_clear"`
	FirstProgressAfterClear time.Duration `json:"first_progress_after_clear"`
	LastFinishAfterStart    time.Duration `json:"last_finish_after_start"`
	LastFinishAfterClear    time.Duration `json:"last_finish_after_clear"`
	QueuePeak               int64         `json:"queue_peak"`
	// DrainTime is the time spent waiting for accepted runs to settle.
	DrainTime    time.Duration     `json:"drain_time"`
	HealthyAfter bool              `json:"healthy_after"`
	Measurements ChaosMeasurements `json:"measurements"`
	Violations   []string          `json:"violations,omitempty"`
	Verdict      string            `json:"verdict"` // PASS or FAIL
	Error        string            `json:"error,omitempty"`
}

// ChaosMeasurements holds numbers only some scenarios record.
type ChaosMeasurements struct {
	// RealtimeResume is the time from Redis coming back to the first run
	// stream event (redis_total_failure).
	RealtimeResume  time.Duration `json:"realtime_resume,omitempty"`
	RealtimeResumed bool          `json:"realtime_resumed,omitempty"`
	// ConnectionsHeld is the number of Postgres connections the harness held
	// to exhaust the server (connection_pool_exhaustion).
	ConnectionsHeld int64 `json:"connections_held,omitempty"`
	// FloodEvents is the number of run events requested; FloodEventsStored
	// is what Postgres holds after the insert (run_event_flood).
	FloodEvents       int64         `json:"flood_events,omitempty"`
	FloodEventsStored int64         `json:"flood_events_stored,omitempty"`
	FloodInsertError  string        `json:"flood_insert_error,omitempty"`
	FloodInsertTime   time.Duration `json:"flood_insert_time,omitempty"`
	// Skew rows are future-dated runs (clock_skew).
	SkewRowsInserted   int64 `json:"skew_rows_inserted,omitempty"`
	SkewRowsSurvived   int64 `json:"skew_rows_survived,omitempty"`
	SkewRowsDispatched int64 `json:"skew_rows_dispatched,omitempty"`
	// Leader numbers describe the reaper's advisory lock (advisory_lock_hold).
	LeaderCyclesWhileHeld int64         `json:"leader_cycles_while_held,omitempty"`
	LeaderRecovery        time.Duration `json:"leader_recovery,omitempty"`
	LeaderRecovered       bool          `json:"leader_recovered,omitempty"`
	LocksHeldAtExhaustion int64         `json:"locks_held_at_exhaustion,omitempty"`
	// Disk numbers describe the full Postgres disk (disk_full).
	// DiskFullError is the first write refused for lack of space, and the
	// corruption check reads every table and index afterwards.
	DiskFilledBytes   int64  `json:"disk_filled_bytes,omitempty"`
	DiskFullError     string `json:"disk_full_error,omitempty"`
	CorruptionChecked bool   `json:"corruption_checked,omitempty"`
	CorruptionError   string `json:"corruption_error,omitempty"`
	EngineRestarts    int64  `json:"engine_restarts,omitempty"`
}

// ChaosEngine runs chaos scenarios during background production load.
type ChaosEngine struct {
	harness   *Harness
	loadRate  int
	projectID string
	jobSlug   string
	// probeJobID is a job slow enough that its run stream is still open when
	// the probe subscribes (redis_total_failure).
	probeJobID string
	trigger    func(ctx context.Context, projectID, jobSlug string, payload map[string]any) (string, error)

	runEventFloodEvents int64

	// Per-scenario state, reset by RunScenario. The chaos action marks the
	// fault window; the load generator fills the ledger.
	ledger       *chaosLedger
	faultStart   time.Time
	faultCleared time.Time
	measure      ChaosMeasurements

	// Tracking
	triggerCount atomic.Int64
	errorCount   atomic.Int64
}

const (
	// chaosWarmup is the steady load before the fault.
	chaosWarmup = 30 * time.Second
	// chaosPostFaultLoad keeps load on after the fault clears, so recovery
	// shows in runs triggered after it.
	chaosPostFaultLoad = 30 * time.Second
	// chaosSettleTimeout bounds the wait for accepted runs to reach a terminal
	// state after load stops. A run still open after it is lost.
	chaosSettleTimeout = 10 * time.Minute
	// defaultRunEventFloodEvents is the run-event count the run_event_flood
	// scenario inserts unless LOADTEST_RUN_EVENT_FLOOD_EVENTS overrides it.
	defaultRunEventFloodEvents = 10_000_000
)

// NewChaosEngine creates a chaos engine attached to the test harness.
func NewChaosEngine(h *Harness, loadRate int, projectID, jobSlug string) *ChaosEngine {
	return &ChaosEngine{
		harness:             h,
		loadRate:            loadRate,
		projectID:           projectID,
		jobSlug:             jobSlug,
		runEventFloodEvents: runEventFloodEventsFromEnv(),
	}
}

// WithRealtimeProbeJob sets the job the realtime probe triggers. It must run
// for at least a second so the probe's stream opens before the run ends.
func (ce *ChaosEngine) WithRealtimeProbeJob(jobID string) *ChaosEngine {
	ce.probeJobID = jobID
	return ce
}

func runEventFloodEventsFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv("LOADTEST_RUN_EVENT_FLOOD_EVENTS"))
	if raw == "" {
		return defaultRunEventFloodEvents
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n <= 0 {
		return defaultRunEventFloodEvents
	}
	return n
}

var listDockerContainerNames = func() ([]string, error) {
	out, err := exec.Command("docker", "ps", "--format", "{{.Names}}").Output()
	if err != nil {
		return nil, fmt.Errorf("docker ps failed: %w", err)
	}
	return splitDockerNames(string(out)), nil
}

func splitDockerNames(out string) []string {
	var names []string
	for line := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
		name := strings.TrimSpace(line)
		if name != "" {
			names = append(names, name)
		}
	}
	return names
}

func envOrDefault(key, def string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return def
}

func expectedContainerName(serviceName string) (string, error) {
	switch serviceName {
	case "postgres":
		return envOrDefault("LOADTEST_POSTGRES_CONTAINER", "strait-postgres"), nil
	case "redis":
		return envOrDefault("LOADTEST_REDIS_CONTAINER", "strait-redis"), nil
	case "strait":
		return envOrDefault("LOADTEST_STRAIT_CONTAINER", "strait-api"), nil
	default:
		return "", fmt.Errorf("unknown loadtest container service %q", serviceName)
	}
}

// findContainer finds the exact running Docker container for a Strait load-test service.
func findContainer(serviceName string) (string, error) {
	expected, err := expectedContainerName(serviceName)
	if err != nil {
		return "", err
	}
	names, err := listDockerContainerNames()
	if err != nil {
		return "", err
	}
	for _, name := range names {
		if name == expected {
			return name, nil
		}
	}
	return "", fmt.Errorf("no running loadtest container %q for service %q", expected, serviceName)
}

func chaosCleanupContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 2*time.Minute)
}

// runEventFloodCleanupContext gives the run_event_flood cleanup room to delete
// millions of rows after the scenario's own context ends.
func runEventFloodCleanupContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), 20*time.Minute)
}

// AllChaosScenarios returns the defined chaos scenarios.
func AllChaosScenarios() []ChaosScenario {
	return []ChaosScenario{
		{Name: "worker_sigkill", Description: "Kill the Strait process, 30s wait, restart. Expect: 0 lost, all recovered <5min"},
		{Name: "database_failover", Description: "SIGKILL the Postgres primary for 10s, then restart it. Expect: <30s downtime, 0 data loss"},
		{Name: "redis_total_failure", Description: "SIGKILL Redis, 2 min downtime. Expect: 0 lost jobs, SSE resumes <10s after recovery"},
		{Name: "connection_pool_exhaustion", Description: "Hold every Postgres connection slot for 30s. Expect: backpressure, no crash, recovery <30s"},
		{Name: "run_event_flood", Description: "Insert 10M run events in one statement (write volume, not a full disk). Expect: runs keep completing, the insert lands whole or not at all"},
		{Name: "disk_full", Description: "Fill the Postgres data disk for 60s. Expect: writes refused, no crash, no corruption, recovery <30s"},
		{Name: "clock_skew", Description: "Jump clock 24h forward. Expect: no incorrect cron/budget/retention behavior"},
		{Name: "cascading_failure", Description: "Redis dies + 10x spike + worker restart simultaneously. Expect: recovery <10min, 0 data loss"},
		{Name: "advisory_lock_hold", Description: "Hold the reaper leader lock past two cycles, kill the holder, then exhaust the lock table. Expect: no deadlock, leader back <45s, 0 lost"},
	}
}

// RunAll runs all chaos scenarios sequentially with background load.
func (ce *ChaosEngine) RunAll(ctx context.Context) ([]ChaosResult, error) {
	scenarios := AllChaosScenarios()
	results := make([]ChaosResult, 0, len(scenarios))

	for _, scenario := range scenarios {
		result := ce.RunScenario(ctx, scenario)
		results = append(results, result)
	}

	return results, nil
}

// RunScenario runs a single chaos scenario with background load and judges it
// against the scenario's expectation.
func (ce *ChaosEngine) RunScenario(ctx context.Context, scenario ChaosScenario) ChaosResult {
	result := ChaosResult{
		Scenario: scenario.Name,
		LoadRate: ce.loadRate,
	}
	fail := func(msg string) ChaosResult {
		result.Error = msg
		result.Violations = append(result.Violations, msg)
		result.Verdict = "FAIL"
		return result
	}

	exp, ok := chaosExpectations[scenario.Name]
	if !ok {
		return fail(fmt.Sprintf("no expectation for scenario %q", scenario.Name))
	}
	if ce.harness == nil {
		return fail("loadtest harness is required")
	}
	if ce.harness.TestServer == nil {
		// Without the endpoint's dispatch ledger the repeat check counts
		// nothing and would pass for any engine.
		return fail("loadtest harness has no test server, so deliveries per run cannot be counted")
	}

	ce.ledger = newChaosLedger()
	ce.faultStart = time.Time{}
	ce.faultCleared = time.Time{}
	ce.measure = ChaosMeasurements{}
	ce.triggerCount.Store(0)
	ce.errorCount.Store(0)
	ts := ce.harness.TestServer
	ts.StartDispatchLedger()
	defer ts.StopDispatchLedger()

	if err := ce.harness.Healthy(ctx); err != nil {
		return fail("strait not healthy before the fault: " + err.Error())
	}

	// Start background load
	loadCtx, loadCancel := context.WithCancel(ctx)
	defer loadCancel()

	var queuePeak atomic.Int64
	load := tick.Open(context.WithoutCancel(ctx), tick.NoLimit)
	load.Go("chaos load", func(context.Context) (tick.None, error) {
		return tick.None{}, ce.generateLoad(loadCtx)
	})
	load.Go("queue peak", task(func() { ce.sampleQueuePeak(loadCtx, &queuePeak) }))

	sleepCtx(ctx, chaosWarmup)
	result.InFlight = ce.ledger.acceptedCount()

	// Execute chaos action
	actionStart := time.Now()
	chaosErr := ce.runChaosAction(ctx, scenario.Name)
	result.RecoveryTime = time.Since(actionStart)
	if chaosErr != nil {
		result.Error = chaosErr.Error()
	}
	if ce.faultStart.IsZero() {
		ce.faultStart = actionStart
	}
	if ce.faultCleared.IsZero() {
		ce.faultCleared = time.Now()
	}
	result.FaultDuration = ce.faultCleared.Sub(ce.faultStart)

	// Keep load on after the fault, then stop it and wait for every accepted
	// run to settle.
	sleepCtx(ctx, chaosPostFaultLoad)
	loadCancel()
	if err := load.Close(context.WithoutCancel(ctx)); err != nil {
		// Without its load a scenario proves nothing, whatever the runs show.
		result.Violations = append(result.Violations, "the background load broke: "+err.Error())
	}
	result.QueuePeak = queuePeak.Load()

	accepted, rejectedBy := ce.ledger.snapshot()
	result.Accepted = int64(len(accepted))
	result.RejectedBy = rejectedBy
	for _, n := range rejectedBy {
		result.Rejected += n
	}

	settleStart := time.Now()
	outcomes, settleErr := ce.settle(ctx, accepted, chaosSettleTimeout)
	result.DrainTime = time.Since(settleStart)
	if settleErr != nil {
		result.Violations = append(result.Violations, "reading run outcomes: "+settleErr.Error())
	}

	// DispatchCount is the number of requests the endpoint received for a run,
	// not the number of distinct runs, so a second delivery shows as a repeat.
	summary := summarizeOutcomes(accepted, outcomes, ts.DispatchCount, ce.faultStart, ce.faultCleared)
	result.Lost = summary.Lost
	result.LostRunIDs = summary.LostIDs
	result.Recovered = result.Accepted - summary.Lost
	result.Completed = summary.Completed
	result.EndedNotCompleted = summary.EndedNotCompleted
	result.EndedBy = summary.EndedBy
	result.Repeated = summary.Repeated
	result.ProgressDuringFault = summary.ProgressDuringFault
	result.ProgressAfterClear = summary.ProgressAfterClear
	result.FirstProgressAfterClear = summary.FirstProgressAfterClear
	result.LastFinishAfterStart = summary.LastFinishAfterStart
	result.LastFinishAfterClear = summary.LastFinishAfterClear
	result.HealthyAfter = ce.waitHealthy(ctx, 30*time.Second) == nil
	result.Measurements = ce.measure

	result.Violations = append(result.Violations, evaluateChaos(exp, result)...)
	if len(result.Violations) == 0 {
		result.Verdict = "PASS"
	} else {
		result.Verdict = "FAIL"
	}
	return result
}

func (ce *ChaosEngine) findPostgresContainer() (string, error) {
	return findContainer("postgres")
}

func (ce *ChaosEngine) findRedisContainer() (string, error) {
	return findContainer("redis")
}

func (ce *ChaosEngine) findStraitContainer() (string, error) {
	return findContainer("strait")
}

func (ce *ChaosEngine) runChaosAction(ctx context.Context, name string) error {
	switch name {
	case "worker_sigkill":
		return ce.chaosWorkerKill(ctx)
	case "database_failover":
		return ce.chaosDatabaseFailover(ctx)
	case "redis_total_failure":
		return ce.chaosRedisFailure(ctx)
	case "connection_pool_exhaustion":
		return ce.chaosPoolExhaustion(ctx)
	case "run_event_flood":
		return ce.chaosRunEventFlood(ctx)
	case "disk_full":
		return ce.chaosDiskFull(ctx)
	case "clock_skew":
		return ce.chaosClockSkew(ctx)
	case "cascading_failure":
		return ce.chaosCascadingFailure(ctx)
	case "advisory_lock_hold":
		return ce.chaosAdvisoryLockHold(ctx)
	default:
		return fmt.Errorf("unknown scenario: %s", name)
	}
}

func (ce *ChaosEngine) markFaultStart() {
	ce.faultStart = time.Now()
}

func (ce *ChaosEngine) markFaultCleared() {
	ce.faultCleared = time.Now()
}

// sleepCtx sleeps for d or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}

// generateLoad triggers runs until ctx ends. It returns an error only when it broke itself.
func (ce *ChaosEngine) generateLoad(ctx context.Context) error {
	ticker := time.NewTicker(time.Second / time.Duration(max(ce.loadRate, 1)))
	defer ticker.Stop()
	inFlight := make(chan struct{}, max(ce.loadRate, 1))

	return runLoad(ctx, func(ctx context.Context, g *tick.Group) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
			select {
			case inFlight <- struct{}{}:
			default:
				ce.errorCount.Add(1)
				ce.ledger.reject("client_saturated")
				continue
			}
			g.Go("trigger", task(func() {
				defer func() { <-inFlight }()
				reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				runID, err := ce.triggerJob(reqCtx, map[string]any{
					"chaos":     true,
					"timestamp": time.Now().UnixMilli(),
				})
				if err != nil {
					// A trigger cut off by the end of the load window is
					// neither accepted nor refused by the API.
					if ctx.Err() != nil {
						return
					}
					ce.errorCount.Add(1)
					ce.ledger.reject(triggerRejectReason(err))
					return
				}
				ce.triggerCount.Add(1)
				ce.ledger.accept(runID)
			}))
		}
	})
}

func (ce *ChaosEngine) triggerJob(ctx context.Context, payload map[string]any) (string, error) {
	if ce.trigger != nil {
		return ce.trigger(ctx, ce.projectID, ce.jobSlug, payload)
	}
	if ce.harness == nil {
		return "", errors.New("loadtest harness is required")
	}
	return ce.harness.TriggerJobRun(ctx, ce.projectID, ce.jobSlug, payload)
}

func (ce *ChaosEngine) sampleQueuePeak(ctx context.Context, peak *atomic.Int64) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			stats, err := ce.harness.GetQueueStats(ctx, ce.projectID)
			if err != nil {
				continue
			}
			if depth := stats.QueueDepth(); depth > peak.Load() {
				peak.Store(depth)
			}
		}
	}
}

// settle is SettleRuns of the scenario's harness.
func (ce *ChaosEngine) settle(ctx context.Context, accepted []string, timeout time.Duration) (map[string]RunOutcome, error) {
	return ce.harness.SettleRuns(ctx, accepted, timeout)
}

// SettleRuns polls Postgres until every accepted run is terminal or the timeout
// passes. It returns the last state seen for each run with a row. Read errors
// are retried until the timeout, since the database may still be recovering.
func (h *Harness) SettleRuns(ctx context.Context, accepted []string, timeout time.Duration) (map[string]RunOutcome, error) {
	deadline := time.Now().Add(timeout)
	outcomes := make(map[string]RunOutcome, len(accepted))
	pending := accepted
	for {
		got, err := h.RunOutcomes(ctx, pending)
		if err != nil {
			if time.Now().After(deadline) || ctx.Err() != nil {
				return outcomes, err
			}
			sleepCtx(ctx, 2*time.Second)
			continue
		}
		still := pending[:0:0]
		for _, id := range pending {
			o, ok := got[id]
			if ok {
				outcomes[id] = o
			}
			if !ok || !chaosRunStatuses[o.Status] {
				still = append(still, id)
			}
		}
		pending = still
		if err := ctx.Err(); err != nil {
			// A canceled settle cannot prove the remaining runs ended, so the
			// caller records it as a violation instead of a pass.
			return outcomes, err
		}
		if len(pending) == 0 || time.Now().After(deadline) {
			return outcomes, nil
		}
		sleepCtx(ctx, 2*time.Second)
	}
}

// waitHealthy polls the API health check until it passes or the timeout ends.
func (ce *ChaosEngine) waitHealthy(ctx context.Context, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		err := ce.harness.Healthy(ctx)
		if err == nil || time.Now().After(deadline) || ctx.Err() != nil {
			return err
		}
		sleepCtx(ctx, time.Second)
	}
}

// Chaos scenario implementations.
// Each injects a specific failure, marks when the fault starts and clears,
// and returns an error only when the fault itself could not be applied. The
// verdict comes from the run outcomes RunScenario reads afterwards.

func (ce *ChaosEngine) chaosWorkerKill(ctx context.Context) error {
	container, err := ce.findStraitContainer()
	if err != nil {
		return fmt.Errorf("find strait container: %w", err)
	}
	return ce.killAndRestart(ctx, container, 30*time.Second)
}

// killAndRestart SIGKILLs a container, holds it down for hold, and starts it
// again. The fault window runs from before the kill to after the start. The
// start uses a context detached from ctx, so a canceled scenario still brings
// the container back for the next one.
func (ce *ChaosEngine) killAndRestart(ctx context.Context, container string, hold time.Duration) error {
	ce.markFaultStart()
	if err := exec.CommandContext(ctx, "docker", "kill", container).Run(); err != nil {
		return fmt.Errorf("kill container %s: %w", container, err)
	}

	sleepCtx(ctx, hold)

	cleanupCtx, cleanupCancel := chaosCleanupContext()
	defer cleanupCancel()
	if err := exec.CommandContext(cleanupCtx, "docker", "start", container).Run(); err != nil {
		return fmt.Errorf("restart container %s: %w", container, err)
	}
	ce.markFaultCleared()
	return nil
}

func (ce *ChaosEngine) chaosDatabaseFailover(ctx context.Context) error {
	container, err := ce.findPostgresContainer()
	if err != nil {
		return fmt.Errorf("find postgres container: %w", err)
	}

	// Drop the primary: SIGKILL ends every connection and forces crash
	// recovery from the WAL, so committed runs must survive it.
	return ce.killAndRestart(ctx, container, 10*time.Second)
}

func (ce *ChaosEngine) chaosRedisFailure(ctx context.Context) error {
	container, err := ce.findRedisContainer()
	if err != nil {
		return fmt.Errorf("find redis container: %w", err)
	}

	// The probe must work before the fault, or a failure after it proves nothing.
	if err := ce.realtimeProbe(ctx); err != nil {
		return fmt.Errorf("realtime probe failed before the fault: %w", err)
	}

	if err := ce.killAndRestart(ctx, container, 2*time.Minute); err != nil {
		return err
	}

	if resume, err := ce.waitRealtimeResume(ctx, ce.faultCleared, 2*time.Minute); err == nil {
		ce.measure.RealtimeResumed = true
		ce.measure.RealtimeResume = resume
	}
	return nil
}

// realtimeProbe triggers a slow run and waits for its first stream event.
func (ce *ChaosEngine) realtimeProbe(ctx context.Context) error {
	if ce.probeJobID == "" {
		return errors.New("no realtime probe job configured")
	}
	runID, err := ce.harness.TriggerJobRun(ctx, ce.projectID, ce.probeJobID, map[string]any{"chaos": "realtime_probe"})
	if err != nil {
		return fmt.Errorf("trigger probe run: %w", err)
	}
	probeCtx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	return ce.harness.WaitRunStreamEvent(probeCtx, ce.projectID, runID)
}

// waitRealtimeResume probes until one succeeds and returns the time from
// since to that success.
func (ce *ChaosEngine) waitRealtimeResume(ctx context.Context, since time.Time, timeout time.Duration) (time.Duration, error) {
	deadline := time.Now().Add(timeout)
	for {
		err := ce.realtimeProbe(ctx)
		if err == nil {
			return time.Since(since), nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return 0, fmt.Errorf("realtime did not resume within %s: %w", timeout, err)
		}
		sleepCtx(ctx, 250*time.Millisecond)
	}
}

// maxPoolExhaustionConns caps the connections the pool scenario opens, so a
// server with a very high max_connections fails the scenario instead of the host.
const maxPoolExhaustionConns = 1000

func (ce *ChaosEngine) chaosPoolExhaustion(ctx context.Context) error {
	if ce.harness.Pool == nil {
		return errors.New("no database pool available")
	}
	dsn := ce.harness.Config.DatabaseURL

	var held []*pgx.Conn
	defer func() {
		cleanupCtx, cleanupCancel := chaosCleanupContext()
		defer cleanupCancel()
		for _, c := range held {
			_ = c.Close(cleanupCtx)
		}
	}()

	// fill opens connections until Postgres refuses with too_many_connections.
	fill := func() error {
		for len(held) < maxPoolExhaustionConns {
			c, err := pgx.Connect(ctx, dsn)
			if err != nil {
				if isPgCode(err, "53300") {
					return nil
				}
				return fmt.Errorf("open pressure connection %d: %w", len(held)+1, err)
			}
			held = append(held, c)
		}
		return fmt.Errorf("postgres accepted %d connections without refusing one", len(held))
	}

	ce.markFaultStart()
	if err := fill(); err != nil {
		return err
	}
	if len(held) == 0 {
		return errors.New("postgres refused the first pressure connection")
	}

	// Drop the other idle connections in this database so Strait's pool must
	// reconnect into a full server, then take the freed slots too.
	ours := make([]int64, 0, len(held))
	for _, c := range held {
		ours = append(ours, int64(c.PgConn().PID()))
	}
	if _, err := held[0].Exec(ctx,
		"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = current_database() AND pid <> ALL($1::bigint[]) AND state = 'idle'",
		ours); err != nil {
		return fmt.Errorf("terminate idle connections: %w", err)
	}
	if err := fill(); err != nil {
		return err
	}
	ce.measure.ConnectionsHeld = int64(len(held))

	// Hold pressure for 30 seconds
	time.Sleep(30 * time.Second)

	cleanupCtx, cleanupCancel := chaosCleanupContext()
	defer cleanupCancel()
	for _, c := range held {
		_ = c.Close(cleanupCtx)
	}
	held = nil
	ce.markFaultCleared()
	return nil
}

// isPgCode reports whether err carries the given Postgres SQLSTATE.
func isPgCode(err error, code string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == code
}

func randomSuffix() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("random suffix: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

func (ce *ChaosEngine) chaosRunEventFlood(ctx context.Context) error {
	if ce.harness.Pool == nil {
		return errors.New("no database pool available")
	}

	suffix, err := randomSuffix()
	if err != nil {
		return err
	}
	floodRunID := testutil.ID("loadtest-flood-" + suffix)
	events := ce.runEventFloodEvents
	if events <= 0 {
		events = defaultRunEventFloodEvents
	}

	ce.markFaultStart()
	tag, err := ce.harness.Pool.Exec(ctx, `
		INSERT INTO runs (id, definition_id, project_id, state, payload, triggered_by, created_at)
		SELECT $3, id, project_id, 'completed', '{}'::jsonb, 'loadtest', NOW()
		FROM jobs
		WHERE project_id = $1 AND (slug = $2 OR id::text = $2)
		LIMIT 1`,
		publicid.UUID(ce.projectID),
		publicid.UUID(ce.jobSlug),
		floodRunID,
	)
	if err != nil {
		return fmt.Errorf("inserting flood run: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("no loadtest job found for project %s and job %s", ce.projectID, ce.jobSlug)
	}

	defer func() {
		cleanupCtx, cleanupCancel := runEventFloodCleanupContext()
		defer cleanupCancel()
		_, _ = ce.harness.Pool.Exec(cleanupCtx, `
			DELETE FROM run_events re
			USING runs jr
			WHERE re.run_id = jr.id
			  AND jr.project_id = $1
			  AND re.run_id = $2
			  AND re.type = 'loadtest_flood'
			  AND re.data @> '{"source":"loadtest","scenario":"run_event_flood"}'::jsonb`,
			publicid.UUID(ce.projectID),
			floodRunID,
		)
		_, _ = ce.harness.Pool.Exec(cleanupCtx, `
			DELETE FROM runs
			WHERE id = $2
			  AND project_id = $1`,
			publicid.UUID(ce.projectID),
			floodRunID,
		)
	}()

	// One statement, so the insert either lands whole or not at all; a
	// partial count afterwards is corruption.
	insertStart := time.Now()
	_, insertErr := ce.harness.Pool.Exec(ctx, `
		INSERT INTO run_events (id, run_id, type, level, message, data, created_at)
		SELECT gen_random_uuid(),
		       $1,
		       'loadtest_flood',
		       'info',
		       'loadtest run event flood',
		       jsonb_build_object('source', 'loadtest', 'scenario', 'run_event_flood'),
		       NOW()
		FROM generate_series(1, $2::bigint)`,
		floodRunID,
		events,
	)
	ce.measure.FloodInsertTime = time.Since(insertStart)
	ce.measure.FloodEvents = events
	if insertErr != nil {
		ce.measure.FloodInsertError = insertErr.Error()
	}

	// A failed insert can take the server down with it (a full disk), so the
	// count retries until Postgres answers again.
	countDeadline := time.Now().Add(2 * time.Minute)
	for {
		err := ce.harness.Pool.QueryRow(ctx,
			`SELECT count(*) FROM run_events WHERE run_id = $1`, floodRunID,
		).Scan(&ce.measure.FloodEventsStored)
		if err == nil {
			break
		}
		if time.Now().After(countDeadline) || ctx.Err() != nil {
			return fmt.Errorf("count flood events: %w", err)
		}
		sleepCtx(ctx, 2*time.Second)
	}

	time.Sleep(10 * time.Second)
	ce.markFaultCleared()
	return nil
}

const (
	// chaosDiskMount is where the chaos stack mounts the Postgres data disk, a
	// small ext4 image of its own (make loadtest-chaos-stack-up).
	chaosDiskMount = "/var/lib/postgresql"
	chaosDiskFill  = chaosDiskMount + "/chaos-fill"
	// fillDiskScript takes the free space of the disk in the pieces that still
	// fit: the load takes space while it runs, and the last blocks of a file
	// system cannot be had in one allocation.
	fillDiskScript = `free() { df -Pk ` + chaosDiskMount + ` | awk 'NR==2 {print $4}'; }
		size=$(free); n=0
		while [ "$size" -ge 4 ] && [ "$n" -lt 200 ]; do
			if fallocate -l "$((size * 1024))" ` + chaosDiskFill + `.$n 2>/dev/null; then size=$(free); else size=$((size / 2)); fi
			n=$((n + 1))
		done
		free`
	// chaosDiskImage is the image as the Postgres container sees its volume.
	chaosDiskImage = "/chaos-disk/postgres.ext4"
	// diskProbeTimeout bounds the write that must be refused.
	diskProbeTimeout = 15 * time.Second
	// maxChaosDiskBytes refuses a disk too large to be the chaos image.
	maxChaosDiskBytes = 64 << 30
	// diskFullHold is how long the disk stays full under load.
	diskFullHold = 60 * time.Second
	// corruptionCheckTimeout covers a recovery and a read of every table and index.
	corruptionCheckTimeout = 10 * time.Minute
	// diskFullState is the SQLSTATE of a write refused for lack of space.
	diskFullState = "53100"
	noSpaceText   = "No space left on device"
)

// requireChaosDisk fails unless the data directory is a loop-mounted image of
// bounded size, so the scenario cannot fill the disk of the machine it runs on.
// mounts is /proc/mounts as the Postgres container sees it.
func requireChaosDisk(mounts string, size int64) error {
	var device string
	for line := range strings.SplitSeq(mounts, "\n") {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[1] == chaosDiskMount {
			device = fields[0]
		}
	}
	if !strings.HasPrefix(device, "/dev/loop") {
		return fmt.Errorf("%s is not on its own loop image (device %q); start the stack with make loadtest-chaos-stack-up", chaosDiskMount, device)
	}
	if size <= 0 || size > maxChaosDiskBytes {
		return fmt.Errorf("%s holds %d bytes, which is not a chaos disk", chaosDiskMount, size)
	}
	return nil
}

// parseDiskFree reads the size and free bytes out of `df -Pk` for one path.
func parseDiskFree(out string) (size, free int64, err error) {
	lines := strings.Split(strings.TrimSpace(out), "\n")
	fields := strings.Fields(lines[len(lines)-1])
	if len(lines) < 2 || len(fields) < 4 {
		return 0, 0, fmt.Errorf("unexpected df output %q", out)
	}
	blocks, err := strconv.ParseInt(fields[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("df size %q: %w", fields[1], err)
	}
	available, err := strconv.ParseInt(fields[3], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("df free %q: %w", fields[3], err)
	}
	return blocks * 1024, available * 1024, nil
}

func dockerOutput(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return string(out), fmt.Errorf("docker %s: %w: %s", args[0], err, strings.TrimSpace(string(out)))
	}
	return string(out), nil
}

func containerRestarts(ctx context.Context, container string) (int64, error) {
	out, err := dockerOutput(ctx, "inspect", "-f", "{{.RestartCount}}", container)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(out), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("restart count %q: %w", out, err)
	}
	return n, nil
}

// retryUntil calls fn every second until it succeeds or ctx ends. Postgres may
// be restarting after running out of space.
func retryUntil(ctx context.Context, fn func() error) error {
	for {
		err := fn()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return err
		}
		sleepCtx(ctx, time.Second)
	}
}

// checkWhenServerUp runs a check of the database until it gets to read it. A
// server that is still recovering says nothing about what is on its disk.
func checkWhenServerUp(ctx context.Context, pause time.Duration,
	check func(context.Context) (string, error),
) (string, error) {
	for {
		out, err := check(ctx)
		lost := strings.Contains(out, "connection to server") ||
			strings.Contains(out, "server closed the connection")
		if err == nil || !lost || ctx.Err() != nil {
			return out, err
		}
		sleepCtx(ctx, pause)
	}
}

// giveDiskBack removes the fill and makes sure the server runs. A server that
// ran out of room for its WAL is down and cannot start until there is some, so
// its disk is then mounted from outside, as an operator would free it.
func giveDiskBack(ctx context.Context, postgres string) error {
	if _, err := dockerOutput(ctx, "exec", postgres, "sh", "-c", "rm -f "+chaosDiskFill+".*"); err != nil {
		if _, err := dockerOutput(ctx, "stop", postgres); err != nil {
			return err
		}
		if _, err := dockerOutput(ctx, "run", "--rm", "--privileged", "--volumes-from", postgres,
			"postgres:19.0", "sh", "-c",
			"mount -o loop "+chaosDiskImage+" /mnt && rm -f /mnt/chaos-fill.* && umount /mnt"); err != nil {
			return err
		}
	}
	// Starting a running container does nothing.
	_, err := dockerOutput(ctx, "start", postgres)
	return err
}

// chaosDiskFull takes every free byte of the Postgres data disk under load,
// holds it, gives the space back, and then reads every table and index.
func (ce *ChaosEngine) chaosDiskFull(ctx context.Context) error {
	if ce.harness.Pool == nil {
		return errors.New("no database pool available")
	}
	postgres, err := ce.findPostgresContainer()
	if err != nil {
		return fmt.Errorf("find postgres container: %w", err)
	}
	engine, err := ce.findStraitContainer()
	if err != nil {
		return fmt.Errorf("find strait container: %w", err)
	}
	mounts, err := dockerOutput(ctx, "exec", postgres, "cat", "/proc/mounts")
	if err != nil {
		return err
	}
	df, err := dockerOutput(ctx, "exec", postgres, "df", "-Pk", chaosDiskMount)
	if err != nil {
		return err
	}
	size, free, err := parseDiskFree(df)
	if err != nil {
		return err
	}
	if err := requireChaosDisk(mounts, size); err != nil {
		return err
	}
	restartsBefore, err := containerRestarts(ctx, engine)
	if err != nil {
		return err
	}

	freeSpace := func() error {
		cleanupCtx, cleanupCancel := chaosCleanupContext()
		defer cleanupCancel()
		return retryUntil(cleanupCtx, func() error { return giveDiskBack(cleanupCtx, postgres) })
	}
	started := time.Now()
	ce.markFaultStart()
	left, err := dockerOutput(ctx, "exec", postgres, "sh", "-c", fillDiskScript)
	if err != nil {
		return errors.Join(err, freeSpace())
	}
	leftKiB, err := strconv.ParseInt(strings.TrimSpace(left), 10, 64)
	if err != nil {
		return errors.Join(fmt.Errorf("free space after the fill %q: %w", left, err), freeSpace())
	}
	ce.measure.DiskFilledBytes = free - leftKiB*1024

	// A write that needs new blocks, so a disk that is not really full cannot pass.
	probeCtx, probeCancel := context.WithTimeout(ctx, diskProbeTimeout)
	defer probeCancel()
	_, probeErr := ce.harness.Pool.Exec(probeCtx, `CREATE TABLE chaos_disk_probe AS
		SELECT repeat('x', 1000) AS filler FROM generate_series(1, 100000)`)
	if probeErr != nil && (isPgCode(probeErr, diskFullState) || strings.Contains(probeErr.Error(), noSpaceText)) {
		ce.measure.DiskFullError = probeErr.Error()
	}
	sleepCtx(ctx, diskFullHold)
	if ce.measure.DiskFullError == "" {
		// A full WAL ends the session instead of the statement, and a probe can run out
		// of time first; the server log says why.
		ce.measure.DiskFullError = serverLogLine(ctx, postgres, started, noSpaceText)
	}
	if err := freeSpace(); err != nil {
		return fmt.Errorf("give the disk its space back: %w", err)
	}
	ce.markFaultCleared()

	cleanupCtx, cleanupCancel := chaosCleanupContext()
	defer cleanupCancel()
	if err := retryUntil(cleanupCtx, func() error {
		_, err := ce.harness.Pool.Exec(cleanupCtx, `DROP TABLE IF EXISTS chaos_disk_probe`)
		return err
	}); err != nil {
		return fmt.Errorf("postgres did not answer after the disk had space again: %w", err)
	}

	restartsAfter, err := containerRestarts(ctx, engine)
	if err != nil {
		return err
	}
	ce.measure.EngineRestarts = restartsAfter - restartsBefore

	checkCtx, checkCancel := context.WithTimeout(ctx, corruptionCheckTimeout)
	defer checkCancel()
	out, err := checkWhenServerUp(checkCtx, time.Second, func(ctx context.Context) (string, error) {
		return dockerOutput(ctx, "exec", postgres,
			"pg_amcheck", "--username=strait", "--database=strait", "--install-missing", "--heapallindexed")
	})
	ce.measure.CorruptionChecked = true
	if err != nil {
		ce.measure.CorruptionError = strings.TrimSpace(out)
	}
	return nil
}

// serverLogLine returns the first line of a container's log since a moment that
// contains text, or the empty string.
func serverLogLine(ctx context.Context, container string, since time.Time, text string) string {
	out, err := dockerOutput(ctx, "logs", "--since", since.UTC().Format(time.RFC3339), container)
	if err != nil {
		return ""
	}
	for line := range strings.SplitSeq(out, "\n") {
		if strings.Contains(line, text) {
			return strings.TrimSpace(line)
		}
	}
	return ""
}

func (ce *ChaosEngine) chaosClockSkew(ctx context.Context) error {
	// We cannot change system time inside containers without privileged access.
	// Instead, simulate clock skew by inserting run rows with created_at
	// set 24 hours in the future. This tests whether the reaper and other
	// time-dependent components (cron scheduling, retention, budget enforcement)
	// handle future timestamps gracefully without panicking or corrupting data.
	if ce.harness.Pool == nil {
		return errors.New("no database pool available for clock skew simulation")
	}

	ce.markFaultStart()
	rows, err := ce.harness.Pool.Query(ctx,
		`WITH target_job AS (
			SELECT id, project_id
			FROM jobs
			WHERE project_id = $1 AND (slug = $2 OR id::text = $2)
			LIMIT 1
		)
		INSERT INTO runs (id, definition_id, project_id, state, payload, triggered_by, created_at, scheduled_at)
		SELECT gen_random_uuid(),
		       id,
		       project_id,
		       'scheduled',
		       jsonb_build_object('source', 'loadtest', 'scenario', 'clock_skew'),
		       'loadtest',
		       NOW() + INTERVAL '24 hours',
		       NOW() + INTERVAL '24 hours'
		FROM target_job, generate_series(1, $3)
		RETURNING id`,
		publicid.UUID(ce.projectID),
		publicid.UUID(ce.jobSlug),
		clockSkewRows,
	)
	if err != nil {
		return fmt.Errorf("insert future-timestamped rows: %w", err)
	}
	skewIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("insert future-timestamped rows: %w", err)
	}
	ce.measure.SkewRowsInserted = int64(len(skewIDs))
	if len(skewIDs) == 0 {
		return fmt.Errorf("no loadtest job found for project %s and job %s", ce.projectID, ce.jobSlug)
	}

	// Allow the reaper and other periodic processes to encounter the skewed rows
	time.Sleep(30 * time.Second)

	// Verify the system is still healthy by checking that no rows were incorrectly
	// reaped or that the system didn't crash
	var remaining int64
	err = ce.harness.Pool.QueryRow(ctx,
		`SELECT COUNT(*) FROM runs
		 WHERE project_id = $1 AND created_at > NOW() + INTERVAL '23 hours'`,
		publicid.UUID(ce.projectID),
	).Scan(&remaining)
	if err != nil {
		return fmt.Errorf("verify clock skew recovery: %w", err)
	}
	ce.measure.SkewRowsSurvived = remaining
	if ts := ce.harness.TestServer; ts != nil {
		for _, id := range skewIDs {
			ce.measure.SkewRowsDispatched += ts.DispatchCount(id)
		}
	}
	ce.markFaultCleared()

	// Clean up the skewed rows before returning so a failed verdict still
	// leaves the table clean for subsequent scenarios. The verdict (every row
	// survives, none is dispatched) is applied by evaluateChaos.
	cleanupCtx, cleanupCancel := chaosCleanupContext()
	defer cleanupCancel()
	_, _ = ce.harness.Pool.Exec(cleanupCtx,
		`DELETE FROM runs
		 WHERE project_id = $1
		   AND payload @> '{"source":"loadtest","scenario":"clock_skew"}'::jsonb
		   AND created_at > NOW() + INTERVAL '23 hours'`,
		publicid.UUID(ce.projectID),
	)
	return nil
}

// clockSkewRows is the number of future-dated runs the clock-skew scenario
// inserts and expects to survive the reaper soak.
const clockSkewRows = 100

// clockSkewVerdict fails the clock-skew scenario when fewer than the inserted
// future-dated rows survived, signalling the reaper deleted not-yet-due runs.
func clockSkewVerdict(remaining, inserted int) error {
	if remaining < inserted {
		return fmt.Errorf("clock skew: expected %d future-dated rows to survive, found %d (reaper deleted not-yet-due runs)", inserted, remaining)
	}
	return nil
}

func (ce *ChaosEngine) chaosCascadingFailure(ctx context.Context) error {
	redisContainer, redisErr := ce.findRedisContainer()
	straitContainer, straitErr := ce.findStraitContainer()
	if redisErr != nil {
		return fmt.Errorf("finding redis container: %w", redisErr)
	}
	if straitErr != nil {
		return fmt.Errorf("finding strait container: %w", straitErr)
	}

	// Simultaneously: kill Redis + spike traffic + kill worker. A part that fails stops no
	// other one, and the containers start again below whatever happened.
	ce.markFaultStart()
	_, cascadeErr := tick.RunAll(ctx, tick.NoLimit, func(_ context.Context, g *tick.Group) (tick.None, error) {
		g.Go("kill redis", func(ctx context.Context) (tick.None, error) {
			if err := exec.CommandContext(ctx, "docker", "kill", redisContainer).Run(); err != nil {
				return tick.None{}, fmt.Errorf("killing redis: %w", err)
			}
			return tick.None{}, nil
		})
		// 10x traffic spike
		g.Go("traffic spike", func(ctx context.Context) (tick.None, error) {
			attempts, successes, err := ce.runTrafficSpike(ctx, 30*time.Second, time.Millisecond)
			if err != nil {
				return tick.None{}, err
			}
			if attempts == 0 || successes == 0 {
				return tick.None{}, fmt.Errorf("cascading traffic spike false-pass guard: attempts=%d successes=%d", attempts, successes)
			}
			return tick.None{}, nil
		})
		g.Go("kill strait", func(ctx context.Context) (tick.None, error) {
			sleepCtx(ctx, 5*time.Second)
			if err := exec.CommandContext(ctx, "docker", "kill", straitContainer).Run(); err != nil {
				return tick.None{}, fmt.Errorf("killing strait container: %w", err)
			}
			return tick.None{}, nil
		})
		return tick.None{}, nil
	})

	// Wait 2 minutes
	time.Sleep(2 * time.Minute)

	// Restart everything
	cleanupCtx, cleanupCancel := chaosCleanupContext()
	defer cleanupCancel()
	if err := exec.CommandContext(cleanupCtx, "docker", "start", redisContainer).Run(); err != nil {
		return fmt.Errorf("restarting redis: %w", err)
	}
	if err := exec.CommandContext(cleanupCtx, "docker", "start", straitContainer).Run(); err != nil {
		return fmt.Errorf("restarting strait: %w", err)
	}
	ce.markFaultCleared()

	return cascadeErr
}

func (ce *ChaosEngine) runTrafficSpike(ctx context.Context, duration, interval time.Duration) (attempted, succeeded int64, err error) {
	if duration <= 0 {
		return 0, 0, errors.New("traffic spike duration must be positive")
	}
	if interval <= 0 {
		return 0, 0, errors.New("traffic spike interval must be positive")
	}

	spikeCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	var attempts atomic.Int64
	var successes atomic.Int64
	var failures atomic.Int64
	limit := min(max(ce.loadRate*10, 1), 1000)
	inFlight := make(chan struct{}, limit)

	err = runLoad(spikeCtx, func(ctx context.Context, g *tick.Group) error {
		for {
			select {
			case <-ctx.Done():
				return nil
			case <-ticker.C:
			}
			select {
			case inFlight <- struct{}{}:
			default:
				failures.Add(1)
				ce.errorCount.Add(1)
				ce.ledger.reject("client_saturated")
				continue
			}
			attempts.Add(1)
			g.Go("spike trigger", task(func() {
				defer func() { <-inFlight }()
				reqCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
				defer cancel()
				runID, err := ce.triggerJob(reqCtx, map[string]any{"chaos": "cascading_spike"})
				if err != nil {
					failures.Add(1)
					ce.errorCount.Add(1)
					ce.ledger.reject(triggerRejectReason(err))
					return
				}
				successes.Add(1)
				ce.triggerCount.Add(1)
				ce.ledger.accept(runID)
			}))
		}
	})
	if err != nil {
		return attempts.Load(), successes.Load(), fmt.Errorf("traffic spike: %w", err)
	}
	if attempts.Load() == 0 {
		return 0, 0, errors.New("traffic spike sent no trigger attempts")
	}
	if successes.Load() == 0 {
		return attempts.Load(), 0, fmt.Errorf("traffic spike had no successful triggers (%d failures)", failures.Load())
	}
	return attempts.Load(), successes.Load(), nil
}

const (
	// reaperLeaderLockID mirrors scheduler.reaperAdvisoryLockID ("StraitRe"),
	// the session advisory lock a Strait process holds for one reaper cycle.
	reaperLeaderLockID int64 = 0x5374726169745265
	// exhaustionLockClass is the first key of the two-key advisory locks the
	// exhaustion phase takes. Two-key locks never collide with Strait's
	// one-key leader locks.
	exhaustionLockClass int32 = 0x4c544c4b
	// leaderLockHold keeps the reaper lock past two default reaper cycles (30 s).
	leaderLockHold = 70 * time.Second
	// maxExhaustionLocks caps the exhaustion phase so a server with a huge
	// lock table fails the scenario instead of running for hours.
	maxExhaustionLocks = 2_000_000
)

func (ce *ChaosEngine) chaosAdvisoryLockHold(ctx context.Context) error {
	if ce.harness.Pool == nil {
		return errors.New("no database pool available")
	}
	dsn := ce.harness.Config.DatabaseURL
	cleanupCtx, cleanupCancel := chaosCleanupContext()
	defer cleanupCancel()

	// Phase 1: a session takes the reaper's leader lock and holds it too long.
	holder, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("open lock holder connection: %w", err)
	}
	defer func() { _ = holder.Close(cleanupCtx) }()

	ce.markFaultStart()
	if err := takeLeaderLock(ctx, holder, 30*time.Second); err != nil {
		return err
	}
	// The reaper holds the lock for a whole cycle and bumps the counter inside
	// it, so every cycle that ran before the lock was taken is in this count.
	cyclesAtHold, err := ce.harness.ReaperCycles(ctx)
	if err != nil {
		return fmt.Errorf("read reaper cycles: %w", err)
	}
	time.Sleep(leaderLockHold)
	cyclesAtRelease, err := ce.harness.ReaperCycles(ctx)
	if err != nil {
		return fmt.Errorf("read reaper cycles: %w", err)
	}
	ce.measure.LeaderCyclesWhileHeld = cyclesAtRelease - cyclesAtHold

	// The holder dies: ending its session releases the lock.
	if err := holder.Close(ctx); err != nil {
		return fmt.Errorf("close lock holder: %w", err)
	}
	releasedAt := time.Now()
	if err := ce.waitReaperCycle(ctx, cyclesAtRelease, 90*time.Second); err == nil {
		ce.measure.LeaderRecovered = true
		ce.measure.LeaderRecovery = time.Since(releasedAt)
	}

	// Phase 2: one session fills the shared lock table, holds it, and dies.
	exhauster, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return fmt.Errorf("open lock exhaustion connection: %w", err)
	}
	defer func() { _ = exhauster.Close(cleanupCtx) }()
	held, err := exhaustAdvisoryLocks(ctx, exhauster)
	ce.measure.LocksHeldAtExhaustion = held
	if err != nil {
		return err
	}
	time.Sleep(15 * time.Second)
	if err := exhauster.Close(cleanupCtx); err != nil {
		return fmt.Errorf("close lock exhaustion connection: %w", err)
	}
	ce.markFaultCleared()
	return nil
}

// takeLeaderLock takes the reaper's leader lock on conn. A reaper cycle holds
// it briefly, so the attempt repeats until the timeout.
func takeLeaderLock(ctx context.Context, conn *pgx.Conn, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		var got bool
		if err := conn.QueryRow(ctx, "SELECT pg_try_advisory_lock($1)", reaperLeaderLockID).Scan(&got); err != nil {
			return fmt.Errorf("take reaper leader lock: %w", err)
		}
		if got {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("reaper leader lock still held by Strait after %s", timeout)
		}
		sleepCtx(ctx, 200*time.Millisecond)
	}
}

// waitReaperCycle waits until the reaper cycle count passes after.
func (ce *ChaosEngine) waitReaperCycle(ctx context.Context, after int64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		n, err := ce.harness.ReaperCycles(ctx)
		if err == nil && n > after {
			return nil
		}
		if time.Now().After(deadline) || ctx.Err() != nil {
			return fmt.Errorf("no reaper cycle within %s", timeout)
		}
		sleepCtx(ctx, 250*time.Millisecond)
	}
}

// exhaustAdvisoryLocks takes advisory locks on conn until Postgres runs out of
// lock table memory, and returns how many the session holds. Session advisory
// locks stay held after the statement that hits the limit fails.
func exhaustAdvisoryLocks(ctx context.Context, conn *pgx.Conn) (int64, error) {
	const batch = 1000
	var taken int64
	for {
		if taken >= maxExhaustionLocks {
			return taken, fmt.Errorf("lock table did not run out after %d advisory locks", taken)
		}
		_, err := conn.Exec(ctx,
			"SELECT pg_try_advisory_lock($1, k) FROM generate_series($2::int, $3::int) AS k",
			exhaustionLockClass, int32(taken), int32(taken+batch-1))
		if err != nil {
			if isPgCode(err, "53200") {
				break
			}
			return taken, fmt.Errorf("take advisory locks: %w", err)
		}
		taken += batch
	}
	var held int64
	if err := conn.QueryRow(ctx,
		"SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()",
	).Scan(&held); err != nil {
		// Reading pg_locks can itself need lock memory; the batch count is a
		// lower bound on what the session holds.
		held = taken
	}
	return held, nil
}

// WriteResults writes chaos results to a JSON file.
func WriteResults(outputDir string, results []ChaosResult) error {
	if err := os.MkdirAll(outputDir, 0o750); err != nil {
		return fmt.Errorf("creating output dir: %w", err)
	}

	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return fmt.Errorf("marshaling results: %w", err)
	}

	path := filepath.Join(outputDir, "chaos_results.json")
	return os.WriteFile(path, data, 0o600)
}
