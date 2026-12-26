//go:build loadtest

package loadtest_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/loadtest"
	"strait/internal/publicid"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// processSigningSecret signs the dispatches of every harness of this process, so the jobs the
// first one created are served by the test servers of the later ones.
var processSigningSecret = sync.OnceValue(func() string {
	if secret := os.Getenv("LOADTEST_ENDPOINT_SIGNING_SECRET"); secret != "" {
		return secret
	}
	return "loadtest_process_" + testutil.ID(time.Now().String())
})

var (
	// sharedProject is the project every harness of this process runs the standard load in. The
	// first harness creates it through the API.
	sharedProject   string
	sharedProjectMu sync.Mutex
)

func setupHarness(t *testing.T) *loadtest.Harness {
	t.Helper()
	sharedProjectMu.Lock()
	defer sharedProjectMu.Unlock()

	h := loadtest.NewHarness(loadtest.HarnessConfig{
		StraitURL:       envOrDefault("LOADTEST_STRAIT_URL", "http://localhost:7676"),
		InternalSecret:  envOrDefault("LOADTEST_INTERNAL_SECRET", os.Getenv("INTERNAL_SECRET")),
		DatabaseURL:     envOrDefault("LOADTEST_DATABASE_URL", os.Getenv("DATABASE_URL")),
		RedisURL:        envOrDefault("LOADTEST_REDIS_URL", os.Getenv("REDIS_URL")),
		TestServerPort:  9000,
		MetricsInterval: 5 * time.Second,
		ProjectID:       sharedProject,
		// A fixed secret lets a later test process reuse jobs an earlier one
		// created; the default is one secret for this process.
		EndpointSigningSecret: processSigningSecret(),
		UnsignedDispatch:      os.Getenv("LOADTEST_UNSIGNED_DISPATCH") == "true",
	})

	ctx := context.Background()
	require.NoError(t, h.Setup(ctx))
	sharedProject = h.ProjectID

	t.Cleanup(func() {
		assert.NoError(t, h.Teardown())
	})

	// A job that exists already is found by its slug, so every harness knows the same jobs.
	_, err := h.SetupLoadTestJobs(ctx, h.ProjectID)
	require.NoError(t, err, "the standard load test jobs")
	return h
}

// TestQuickValidation runs a reduced-scale throughput check: 5 s steps, 3 minutes at most.
// Use: LOADTEST_QUICK=true go test -tags=loadtest -run TestQuickValidation -timeout 15m ./internal/loadtest/...
func TestQuickValidation(t *testing.T) {
	if os.Getenv("LOADTEST_QUICK") == "" {
		t.Skip("set LOADTEST_QUICK=true to run")
	}

	h := setupHarness(t)
	scenario := loadtest.QuickValidation()

	t.Logf("running scenario: %s", scenario.Name)
	t.Logf("description: %s", scenario.Description)

	engine := loadtest.NewRampEngine(*scenario.RampConfig, func(ctx context.Context) error {
		return h.TriggerJob(ctx, h.ProjectID, h.ResolveJobID("loadtest-fast-echo"), map[string]any{
			"timestamp": time.Now().UnixMilli(),
		})
	})

	result, err := engine.Run(context.Background())
	require.NoError(t, err)

	t.Logf("max sustained rate: %d jobs/sec", result.MaxRate)
	t.Logf("breaking rate: %d jobs/sec", result.BreakingRate)
	t.Logf("bottleneck: %s", result.Bottleneck)
	t.Logf("total operations: %d", result.TotalOperations)
	t.Logf("total errors: %d", result.TotalErrors)
	t.Logf("duration: %s", result.Duration)
	require.NoError(t, h.WriteResult("quick_validation.json",

		result))
	assert.GreaterOrEqual(t,

		result.MaxRate,
		10,
	)

	// Basic assertions
}

// TestThroughputCeiling finds the maximum sustained throughput.
// Use: go test -tags=loadtest -run TestThroughputCeiling -timeout 2h ./internal/loadtest/...
func TestThroughputCeiling(t *testing.T) {
	h := setupHarness(t)
	scenario := loadtest.ThroughputCeiling()

	t.Logf("running scenario: %s", scenario.Name)

	engine := loadtest.NewRampEngine(*scenario.RampConfig, func(ctx context.Context) error {
		return h.TriggerJob(ctx, h.ProjectID, h.ResolveJobID("loadtest-fast-echo"), map[string]any{
			"timestamp": time.Now().UnixMilli(),
		})
	})

	// Set queue depth monitoring
	engine.SetQueueDepthFn(func() int64 {
		stats, err := h.GetQueueStats(context.Background(), h.ProjectID)
		if err != nil {
			return 0
		}
		return stats.QueueDepth()
	})

	result, err := engine.Run(context.Background())
	require.NoError(t, err)

	t.Logf("=== THROUGHPUT CEILING RESULTS ===")
	t.Logf("max sustained: %d jobs/sec", result.MaxRate)
	t.Logf("breaks at: %d jobs/sec", result.BreakingRate)
	t.Logf("bottleneck: %s", result.Bottleneck)
	t.Logf("total operations: %d", result.TotalOperations)
	t.Logf("total errors: %d", result.TotalErrors)

	for _, step := range result.Steps {
		t.Logf("  rate=%d ops=%d errs=%d p50=%s p95=%s p99=%s queue=%d",
			step.Rate, step.Operations, step.Errors,
			step.LatencyP50, step.LatencyP95, step.LatencyP99,
			step.QueueDepth)
	}
	assert.NoError(t, h.WriteResult("throughput_ceiling.json",

		result))
}

// TestConcurrencyCeiling finds the maximum concurrent connections for HTTP-mode dispatch.
// Use: go test -tags=loadtest -run TestConcurrencyCeiling -timeout 1h ./internal/loadtest/...
func TestConcurrencyCeiling(t *testing.T) {
	h := setupHarness(t)

	// Subtest: HTTP concurrency ceiling
	t.Run("HTTP", func(t *testing.T) {
		scenario := loadtest.ConcurrencyCeiling()
		t.Logf("running: HTTP concurrency ceiling")

		engine := loadtest.NewRampEngine(*scenario.RampConfig, func(ctx context.Context) error {
			return h.TriggerJob(ctx, h.ProjectID, h.ResolveJobID("loadtest-fast-echo"), map[string]any{
				"timestamp": time.Now().UnixMilli(),
			})
		})

		// Use a shorter context than the test timeout to allow goroutine cleanup
		ctx, cancel := context.WithTimeout(context.Background(), 14*time.Minute)
		defer cancel()

		result, err := engine.Run(ctx)
		require.NoError(t, err)

		t.Logf("=== HTTP CONCURRENCY CEILING ===")
		t.Logf("max sustained: %d concurrent | breaks at: %d | bottleneck: %s",
			result.MaxRate, result.BreakingRate, result.Bottleneck)

		for _, step := range result.Steps {
			t.Logf("  concurrent=%d ops=%d errs=%d error_rate=%.2f%% p99=%s",
				step.Rate, step.Operations, step.Errors,
				step.ErrorRate*100, step.LatencyP99)
		}
		assert.NoError(t, h.WriteResult("concurrency_ceiling_http.json",

			result,
		))
	})
}

// TestEndurance runs at 70% of throughput ceiling for extended duration.
// Use: LOADTEST_DURATION=24h go test -tags=loadtest -run TestEndurance -timeout 26h ./internal/loadtest/...
func TestEndurance(t *testing.T) {
	duration := 24 * time.Hour
	if v := os.Getenv("LOADTEST_DURATION"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			duration = d
		}
	}

	// Read throughput ceiling from previous results to compute 70%
	targetRate := 100 // Default if no prior result
	if data, err := os.ReadFile("loadtest-results/latest/throughput_ceiling.json"); err == nil {
		var prior loadtest.RampResult
		if json.Unmarshal(data, &prior) == nil && prior.MaxRate > 0 {
			targetRate = int(float64(prior.MaxRate) * 0.7)
		}
	}

	if v := os.Getenv("LOADTEST_TARGET_RATE"); v != "" {
		_, err := fmt.Sscanf(v, "%d", &targetRate)
		require.NoError(t, err, "LOADTEST_TARGET_RATE is a number")
	}

	h := setupHarness(t)

	t.Logf("running endurance test: %d jobs/sec for %s", targetRate, duration)

	// Create endurance runner with spike injection and alert thresholds
	runner := loadtest.NewEnduranceRunner(loadtest.EnduranceConfig{
		TargetRate:     targetRate,
		Duration:       duration,
		SpikeInterval:  4 * time.Hour,
		SpikeMultiple:  10,
		SpikeDuration:  5 * time.Minute,
		LongRunJobs:    20,
		LongRunMinutes: 240,
		AlertThresholds: loadtest.AlertThresholds{
			MemoryGrowthPerHourMB:  100,
			GoroutineGrowthPerHour: 1000,
			P99GrowthPerHourPct:    10,
			ErrorGrowthPerHourPct:  0.1,
		},
	})

	result, alerts, err := runner.Run(context.Background(), h)
	require.NoError(t, err)

	t.Logf("=== ENDURANCE RESULTS ===")
	t.Logf("duration: %s", result.Duration)
	t.Logf("total operations: %d", result.TotalOperations)
	t.Logf("total errors: %d", result.TotalErrors)
	t.Logf("spikes injected: %d", result.SpikesInjected)
	t.Logf("long-run jobs completed: %d/%d", result.LongRunCompleted, result.LongRunTotal)

	// Report alerts
	for _, alert := range alerts {
		t.Logf("ALERT [%s]: %s (hour %d)", alert.Severity, alert.Message, alert.Hour)
		assert.False(t, alert.Severity ==
			"LEAK" ||
			alert.Severity ==
				"DEGRADATION",
		)
	}

	// Check for memory leaks: compare first and last metric snapshots
	snapshots := h.Metrics.Snapshots()
	if len(snapshots) >= 2 {
		first := snapshots[0]
		last := snapshots[len(snapshots)-1]
		heapGrowth := float64(last.Go.HeapAlloc) / max(float64(first.Go.HeapAlloc), 1)
		goroutineGrowth := float64(last.Go.Goroutines) / max(float64(first.Go.Goroutines), 1)

		t.Logf("heap growth: %.2fx (%d -> %d bytes)", heapGrowth, first.Go.HeapAlloc, last.Go.HeapAlloc)
		t.Logf("goroutine growth: %.2fx (%d -> %d)", goroutineGrowth, first.Go.Goroutines, last.Go.Goroutines)
		assert.LessOrEqual(t, heapGrowth,

			3.0)
		assert.LessOrEqual(t, goroutineGrowth,

			2.0,
		)
	}
	assert.NoError(t, h.WriteResult("endurance.json",

		result,
	))
	assert.NoError(t, h.WriteResult("endurance_alerts.json",

		alerts))
}

// TestTestServerEndpoints validates the test HTTP server works correctly.
func TestTestServerEndpoints(t *testing.T) {
	// The smoke test checks that each endpoint answers; signature verification has
	// its own coverage in security_test.go.
	srv := loadtest.NewTestServer(0, loadtest.WithUnsignedDispatch())
	require.NoError(t, srv.
		Start())

	defer srv.Close()

	client := &http.Client{Timeout: 10 * time.Second}

	endpoints := []struct {
		name   string
		path   string
		method string
		body   string
	}{
		{"fast_echo", "/fast-echo", "POST", `{"test": true}`},
		{"slow_process", "/slow-process", "POST", `{}`},
		{"variable_load", "/variable-load", "POST", `{}`},
		{"flaky", "/flaky", "POST", `{}`},
		{"memory_heavy", "/memory-heavy", "POST", `{}`},
		{"cost_reporter", "/cost-reporter", "POST", `{}`},
		{"health", "/health", "GET", ""},
		{"stats", "/stats", "GET", ""},
	}

	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			url := fmt.Sprintf("http://%s%s", srv.Addr(), ep.path)
			var req *http.Request
			var err error

			if ep.method == "POST" {
				req, err = http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewBufferString(ep.body))
				req.Header.Set("Content-Type", "application/json")
			} else {
				req, err = http.NewRequestWithContext(t.Context(), http.MethodGet, url, http.NoBody)
			}
			require.NoError(t, err)

			resp, err := client.Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()
			assert.False(t, ep.name !=
				"flaky" &&
				resp.
					StatusCode !=
					http.StatusOK,
			)

			// Flaky endpoint may return 500 - that's expected
		})
	}

	snap := srv.Snapshot()
	assert.NotEqual(t, 0, snap.
		Total)

	t.Logf("server stats: total=%d", snap.Total)
}

// chaosScenarioTitles names each chaos subtest after the durability scenarios
// (docs/coverage/durability.md) it proves. The scenario name stays in the
// title so -run TestChaosScenarios/worker_sigkill still selects it.
var chaosScenarioTitles = map[string]string{
	"worker_sigkill":             "DUR-098 worker_sigkill loses no run and settles within 5 minutes of restart",
	"database_failover":          "DUR-072 DUR-099 database_failover loses no run and is down under 30 s",
	"redis_total_failure":        "DUR-067 DUR-100 redis_total_failure loses no run and realtime resumes under 10 s",
	"connection_pool_exhaustion": "DUR-073 DUR-101 connection_pool_exhaustion backpressures without a crash and recovers under 30 s",
	"run_event_flood":            "DUR-075 run_event_flood keeps runs working without a partial write",
	"disk_full":                  "DUR-102 disk_full refuses writes without corruption and recovers under 30 s",
	"clock_skew":                 "DUR-091 DUR-103 clock_skew keeps future-dated runs and does not deliver them early",
	"cascading_failure":          "DUR-104 cascading_failure loses no run and settles within 10 minutes",
	"advisory_lock_hold":         "DUR-074 advisory_lock_hold does not deadlock and the leader returns under 45 s",
}

func newChaosEngine(h *loadtest.Harness) *loadtest.ChaosEngine {
	return loadtest.NewChaosEngine(h, 100, h.ProjectID, h.ResolveJobID("loadtest-fast-echo")).
		WithRealtimeProbeJob(h.ResolveJobID("loadtest-slow-process"))
}

func logChaosResult(t *testing.T, r loadtest.ChaosResult) {
	t.Helper()
	t.Logf("CHAOS: %s | VERDICT: %s", r.Scenario, r.Verdict)
	t.Logf("Load: ~%d runs/sec | accepted before fault: %d | accepted: %d | rejected: %d (%v)",
		r.LoadRate, r.InFlight, r.Accepted, r.Rejected, r.RejectedBy)
	t.Logf("Lost: %d | Repeated: %d | Completed: %d | Ended not completed: %d (%v)",
		r.Lost, r.Repeated, r.Completed, r.EndedNotCompleted, r.EndedBy)
	t.Logf("Fault: %s | progress during fault: %d | first progress after clear: %s (%v) | last finish after start: %s, after clear: %s",
		r.FaultDuration, r.ProgressDuringFault, r.FirstProgressAfterClear, r.ProgressAfterClear, r.LastFinishAfterStart, r.LastFinishAfterClear)
	t.Logf("Action: %s | settle: %s | queue peak: %d | healthy after: %v | measurements: %+v",
		r.RecoveryTime, r.DrainTime, r.QueuePeak, r.HealthyAfter, r.Measurements)
	for _, v := range r.Violations {
		t.Logf("VIOLATION: %s", v)
	}
}

// TestChaosScenarios runs each chaos scenario as an individual subtest against
// the chaos stack (make loadtest-chaos-stack-up). Each verdict counts lost and
// repeated runs from Postgres and the endpoint's dispatch ledger.
// Use: go test -tags=loadtest -run TestChaosScenarios -timeout 4h ./internal/loadtest/...
// Or run a single scenario: go test -tags=loadtest -run TestChaosScenarios/worker_sigkill -timeout 30m.
func TestChaosScenarios(t *testing.T) {
	h := setupHarness(t)
	ce := newChaosEngine(h)

	for _, scenario := range loadtest.AllChaosScenarios() {
		title, ok := chaosScenarioTitles[scenario.Name]
		require.True(t, ok, "chaos scenario %q has no scenario title", scenario.Name)
		t.Run(title, func(t *testing.T) {
			result := ce.RunScenario(context.Background(), scenario)
			logChaosResult(t, result)
			require.NoError(t, h.WriteResult("chaos_"+scenario.Name+".json", result))
			assert.Empty(t, result.Violations)
			assert.Equal(t, "PASS", result.Verdict)
		})
	}
}

// TestChaosAll runs every chaos scenario in sequence under background load.
// Use: go test -tags=loadtest -run TestChaosAll -timeout 4h ./internal/loadtest/...
func TestChaosAll(t *testing.T) {
	t.Run("DUR-105 every chaos scenario passes in sequence under background load", func(t *testing.T) {
		h := setupHarness(t)
		ce := newChaosEngine(h)

		results, err := ce.RunAll(context.Background())
		require.NoError(t, err)
		require.Len(t, results, len(loadtest.AllChaosScenarios()))

		passed := 0
		for _, r := range results {
			logChaosResult(t, r)
			if r.Verdict == "PASS" {
				passed++
				continue
			}
			assert.Failf(t, "chaos scenario failed", "%s: %v", r.Scenario, r.Violations)
		}

		t.Logf("=== CHAOS SUMMARY: %d/%d passed ===", passed, len(results))
		assert.NoError(t, h.WriteResult("chaos_all.json", results))
	})
}

// TestEnduranceWeekend runs at 70% of throughput ceiling for 72 hours.
// Use: go test -tags=loadtest -run TestEnduranceWeekend -timeout 74h ./internal/loadtest/...
func TestEnduranceWeekend(t *testing.T) {
	duration := 72 * time.Hour
	if v := os.Getenv("LOADTEST_DURATION"); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			duration = d
		}
	}

	targetRate := 100
	if data, err := os.ReadFile("loadtest-results/latest/throughput_ceiling.json"); err == nil {
		var prior loadtest.RampResult
		if json.Unmarshal(data, &prior) == nil && prior.MaxRate > 0 {
			targetRate = int(float64(prior.MaxRate) * 0.7)
		}
	}
	if v := os.Getenv("LOADTEST_TARGET_RATE"); v != "" {
		_, err := fmt.Sscanf(v, "%d", &targetRate)
		require.NoError(t, err, "LOADTEST_TARGET_RATE is a number")
	}

	h := setupHarness(t)
	t.Logf("running 72h weekend endurance: %d jobs/sec for %s", targetRate, duration)

	runner := loadtest.NewEnduranceRunner(loadtest.EnduranceConfig{
		TargetRate:     targetRate,
		Duration:       duration,
		SpikeInterval:  4 * time.Hour,
		SpikeMultiple:  10,
		SpikeDuration:  5 * time.Minute,
		LongRunJobs:    20,
		LongRunMinutes: 240,
		AlertThresholds: loadtest.AlertThresholds{
			MemoryGrowthPerHourMB:  100,
			GoroutineGrowthPerHour: 1000,
			P99GrowthPerHourPct:    10,
			ErrorGrowthPerHourPct:  0.1,
		},
	})

	result, alerts, err := runner.Run(context.Background(), h)
	require.NoError(t, err)

	t.Logf("=== 72H ENDURANCE RESULTS ===")
	t.Logf("duration: %s", result.Duration)
	t.Logf("total operations: %d", result.TotalOperations)
	t.Logf("total errors: %d", result.TotalErrors)
	t.Logf("spikes injected: %d", result.SpikesInjected)
	t.Logf("long-run jobs completed: %d/%d", result.LongRunCompleted, result.LongRunTotal)
	t.Logf("alerts: %d", len(alerts))

	for _, alert := range alerts {
		t.Logf("ALERT [%s]: %s (hour %d)", alert.Severity, alert.Message, alert.Hour)
		assert.False(t, alert.Severity ==
			"LEAK" ||
			alert.Severity ==
				"DEGRADATION",
		)
	}
	assert.NoError(t, h.WriteResult("endurance_weekend.json",

		result))
}

// TestProductionValidation runs load tests against a deployed Strait instance.
// Use: LOADTEST_STRAIT_URL=https://strait.example.com go test -tags=loadtest -run TestProductionValidation -timeout 2h ./internal/loadtest/...
func TestProductionValidation(t *testing.T) {
	straitURL := os.Getenv("LOADTEST_STRAIT_URL")
	if straitURL == "" || straitURL == "http://localhost:7676" {
		t.Skip("set LOADTEST_STRAIT_URL to a production deployment URL to run")
	}

	h := setupHarness(t)
	scenario := loadtest.ProductionValidation()

	t.Logf("running production validation against %s", straitURL)

	engine := loadtest.NewRampEngine(*scenario.RampConfig, func(ctx context.Context) error {
		return h.TriggerJob(ctx, h.ProjectID, h.ResolveJobID("loadtest-fast-echo"), map[string]any{
			"timestamp": time.Now().UnixMilli(),
			"source":    "production_validation",
		})
	})

	engine.SetQueueDepthFn(func() int64 {
		stats, err := h.GetQueueStats(context.Background(), h.ProjectID)
		if err != nil {
			return 0
		}
		return stats.QueueDepth()
	})

	result, err := engine.Run(context.Background())
	require.NoError(t, err)

	t.Logf("=== PRODUCTION VALIDATION RESULTS ===")
	t.Logf("max sustained: %d jobs/sec", result.MaxRate)
	t.Logf("breaks at: %d jobs/sec", result.BreakingRate)
	t.Logf("bottleneck: %s", result.Bottleneck)
	t.Logf("total operations: %d", result.TotalOperations)
	t.Logf("total errors: %d", result.TotalErrors)

	for _, step := range result.Steps {
		t.Logf("  rate=%d ops=%d errs=%d p50=%s p95=%s p99=%s queue=%d",
			step.Rate, step.Operations, step.Errors,
			step.LatencyP50, step.LatencyP95, step.LatencyP99,
			step.QueueDepth)
	}
	assert.NoError(t, h.WriteResult("production_validation.json",

		result))
}

// Every size below is a setting. The default is the small run a 4 vCPU sandbox holds, enough to
// show the check works; the full size of the row is in the comment and in the README.

func settingInt(t *testing.T, name string, def int) int {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	require.NoErrorf(t, err, "%s is a number", name)
	return n
}

func settingFloat(t *testing.T, name string, def float64) float64 {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	f, err := strconv.ParseFloat(v, 64)
	require.NoErrorf(t, err, "%s is a number", name)
	return f
}

func settingDuration(t *testing.T, name string, def time.Duration) time.Duration {
	t.Helper()
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	d, err := time.ParseDuration(v)
	require.NoErrorf(t, err, "%s is a duration", name)
	return d
}

// triggerLedger records what a load's triggers got: the runs the API accepted and the refusals by
// reason (http_<code>, timeout, transport).
type triggerLedger struct {
	mu       sync.Mutex
	accepted []string
	refused  map[string]int
}

func newTriggerLedger() *triggerLedger { return &triggerLedger{refused: map[string]int{}} }

// trigger sends one trigger and records its answer. A trigger cut short because the load ended
// is not recorded: the run may exist, but the caller never heard of it.
func (l *triggerLedger) trigger(ctx context.Context, h *loadtest.Harness, projectID, jobID string, payload any) error {
	id, err := h.TriggerJobRun(ctx, projectID, jobID, payload)
	if ctx.Err() != nil && err != nil {
		return err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if err == nil {
		l.accepted = append(l.accepted, id)
		return nil
	}
	var status *loadtest.TriggerStatusError
	switch {
	case errors.As(err, &status):
		l.refused["http_"+strconv.Itoa(status.StatusCode)]++
	case errors.Is(err, context.DeadlineExceeded):
		l.refused["timeout"]++
	default:
		l.refused["transport"]++
	}
	return err
}

func (l *triggerLedger) snapshot() (accepted []string, refused map[string]int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.accepted), maps.Clone(l.refused)
}

// lostRuns returns the accepted runs that have no row or did not end within the settle window.
func lostRuns(accepted []string, outcomes map[string]loadtest.RunOutcome) []string {
	var lost []string
	for _, id := range accepted {
		o, ok := outcomes[id]
		if !ok || !loadtest.IsFinalRunStatus(o.Status) {
			lost = append(lost, id)
		}
	}
	return lost
}

// TestProductionSimulation runs the multi-tenant simulation, every tenant in a project of its
// own, and judges fairness from the runs in the database.
//
// Full size (LOAD-004): LOADTEST_TENANTS=500 to 2000, LOADTEST_DURATION=4h,
// LOADTEST_TENANT_RATE_SCALE=1, LOADTEST_TIME_OF_DAY=true.
func TestProductionSimulation(t *testing.T) {
	tenantCount := settingInt(t, "LOADTEST_TENANTS", 20)
	duration := settingDuration(t, "LOADTEST_DURATION", time.Minute)
	// The simulated tenants trigger 1 to 25 runs a minute; the small run scales that up so every
	// tenant triggers in a minute.
	rateScale := settingFloat(t, "LOADTEST_TENANT_RATE_SCALE", 20)
	ratio := settingFloat(t, "LOADTEST_FAIRNESS_RATIO", 3)
	floor := settingDuration(t, "LOADTEST_FAIRNESS_FLOOR", 100*time.Millisecond)
	settle := settingDuration(t, "LOADTEST_SETTLE", 2*time.Minute)

	t.Run("LOAD-004 production simulation starves no tenant and keeps the slowest within 3 times the median", func(t *testing.T) {
		h := setupHarness(t)
		ctx := context.Background()
		scenario := loadtest.ProductionSimulation(tenantCount, duration)
		tenants, projects, err := h.CreateTenantProjects(ctx, scenario.TenantConfig.Tenants)
		require.NoError(t, err)
		for i := range tenants {
			tenants[i].RunsPerMinute *= rateScale
		}
		config := *scenario.TenantConfig
		config.Tenants = tenants
		config.TimeOfDayCurve = os.Getenv("LOADTEST_TIME_OF_DAY") == "true"
		t.Logf("running %s: %d tenants for %s, rate scale %.0f", scenario.Name, len(tenants), duration, rateScale)

		ledger := newTriggerLedger()
		sim := loadtest.NewTenantSimulator(config, func(ctx context.Context, tenant loadtest.TenantProfile, jobType string) error {
			return ledger.trigger(ctx, h, tenant.ID, projects[tenant.ID].JobID, map[string]any{
				"job_type": jobType, "timestamp": time.Now().UnixMilli(),
			})
		})

		// Error scenarios run beside the tenants, in the shared project, at 50 a minute.
		errorCtx, errorCancel := context.WithCancel(ctx)
		defer errorCancel()
		errorInjector := loadtest.NewErrorInjector(h, h.ProjectID, 50)
		injecting := tasks.New(t)
		injecting.Go(func() { assert.NoError(t, errorInjector.Run(errorCtx)) })

		began := time.Now().Add(-time.Second)
		result, err := sim.Run(ctx)
		require.NoError(t, err)
		errorCancel()
		injecting.Wait()

		ids := slices.Collect(maps.Keys(projects))
		var starts map[string]*loadtest.TenantStarts
		deadline := time.Now().Add(settle)
		for {
			starts, err = h.StartLatencies(ctx, ids, began)
			require.NoError(t, err)
			waiting := 0
			for _, s := range starts {
				waiting += s.NotStarted
			}
			if waiting == 0 || time.Now().After(deadline) {
				break
			}
			time.Sleep(time.Second)
		}
		report := loadtest.EvaluateFairness(starts, ratio, floor)
		_, refused := ledger.snapshot()

		t.Logf("triggers accepted %d, refused %v, %.1f runs/s, error scenarios %d", result.TotalRuns, refused, result.RunsPerSecond, errorInjector.Injected())
		t.Logf("fairness: %d tenants, starved %v, not started %d, median p99 %s, slowest p99 %s (%s), bound %s",
			report.Tenants, report.Starved, report.NotStarted, report.MedianP99, report.SlowestP99, report.Slowest, report.Bound)
		require.NoError(t, h.WriteResult("production_simulation.json", map[string]any{"result": result, "fairness": report}))

		for id, s := range starts {
			assert.GreaterOrEqualf(t, s.Created, int(result.PerTenant[id].Runs), "tenant %s: every accepted trigger has a run", id)
		}
		assert.Empty(t, report.Starved, "tenants with no run started")
		assert.Zero(t, report.NotStarted, "runs not started within %s of the load", settle)
		assert.LessOrEqualf(t, report.SlowestP99, report.Bound,
			"slowest tenant p99 %s over %.0f times the median %s", report.SlowestP99, ratio, report.MedianP99)
	})
}

// TestBreakingPoint adds tenants step by step until the error rate passes 0.1% or the last step.
// The server must fail by backpressure: every refusal is a 429 or a 503, no other 5xx and no
// broken connection, and no accepted run is lost.
//
// Full size (LOAD-005): LOADTEST_BREAK_TENANTS=100, LOADTEST_BREAK_STEP_TENANTS=100,
// LOADTEST_BREAK_STEP=30m, LOADTEST_BREAK_STEPS=0 (until it breaks), LOADTEST_TENANT_RATE_SCALE=1.
func TestBreakingPoint(t *testing.T) {
	startTenants := settingInt(t, "LOADTEST_BREAK_TENANTS", 10)
	stepTenants := settingInt(t, "LOADTEST_BREAK_STEP_TENANTS", 10)
	stepDuration := settingDuration(t, "LOADTEST_BREAK_STEP", 30*time.Second)
	maxSteps := settingInt(t, "LOADTEST_BREAK_STEPS", 3)
	rateScale := settingFloat(t, "LOADTEST_TENANT_RATE_SCALE", 20)
	settle := settingDuration(t, "LOADTEST_SETTLE", 2*time.Minute)

	t.Run("LOAD-005 breaking point refuses by 429 or 503 and loses no accepted run", func(t *testing.T) {
		h := setupHarness(t)
		ctx := context.Background()

		type step struct {
			Tenants    int            `json:"tenants"`
			Accepted   int64          `json:"accepted"`
			Refused    map[string]int `json:"refused"`
			RunsPerSec float64        `json:"runs_per_sec"`
			ErrorRate  float64        `json:"error_rate"`
		}
		var (
			steps     []step
			tenants   []loadtest.TenantProfile
			projects  = map[string]loadtest.TenantProject{}
			ledger    = newTriggerLedger()
			breakWhy  string
			lastCount int
		)
		for n := startTenants; maxSteps <= 0 || len(steps) < maxSteps; n += stepTenants {
			added, more, err := h.CreateTenantProjects(ctx, loadtest.GenerateTenants(n-len(tenants)))
			require.NoError(t, err)
			for i := range added {
				added[i].RunsPerMinute *= rateScale
			}
			tenants = append(tenants, added...)
			maps.Copy(projects, more)

			sim := loadtest.NewTenantSimulator(loadtest.TenantSimulatorConfig{Tenants: tenants, Duration: stepDuration},
				func(ctx context.Context, tenant loadtest.TenantProfile, _ string) error {
					return ledger.trigger(ctx, h, tenant.ID, projects[tenant.ID].JobID, map[string]any{"timestamp": time.Now().UnixMilli()})
				})
			res, err := sim.Run(ctx)
			require.NoError(t, err)
			accepted, refused := ledger.snapshot()
			errorRate := float64(res.TotalErrors) / max(float64(res.TotalRuns+res.TotalErrors), 1)
			steps = append(steps, step{Tenants: n, Accepted: int64(len(accepted) - lastCount), Refused: refused, RunsPerSec: res.RunsPerSecond, ErrorRate: errorRate})
			lastCount = len(accepted)
			t.Logf("%d tenants: %.1f runs/s, errors %d (%.4f), refusals so far %v", n, res.RunsPerSecond, res.TotalErrors, errorRate, refused)
			if errorRate > 0.001 {
				breakWhy = fmt.Sprintf("error rate %.4f at %d tenants", errorRate, n)
				break
			}
		}

		accepted, refused := ledger.snapshot()
		outcomes, err := h.SettleRuns(ctx, accepted, settle)
		require.NoError(t, err)
		lost := lostRuns(accepted, outcomes)
		t.Logf("break: %q; accepted %d, refused %v, lost %d", breakWhy, len(accepted), refused, len(lost))
		require.NoError(t, h.WriteResult("breaking_point.json", map[string]any{
			"steps": steps, "break": breakWhy, "accepted": len(accepted), "refused": refused, "lost": len(lost),
		}))

		for reason, n := range refused {
			assert.Containsf(t, []string{"http_429", "http_503"}, reason, "%d triggers refused with %s, which is not backpressure", n, reason)
		}
		assert.Emptyf(t, lost, "accepted runs lost (no row, or not ended within %s)", settle)
	})
}

// TestErrorScenarios triggers every error scenario and counts each run's final state against the
// state the scenario must end in. An HTTP job sees only the answer of its endpoint: a success
// completes; an error, a call that never answers and a dropped connection fail the only attempt,
// which ends the run dead_letter (docs/architecture/run-lifecycle.md, attempt timeout).
//
// Full size (LOAD-006): LOADTEST_ERROR_RUNS=100.
func TestErrorScenarios(t *testing.T) {
	runs := settingInt(t, "LOADTEST_ERROR_RUNS", 5)
	settle := settingDuration(t, "LOADTEST_SETTLE", 2*time.Minute)
	scenarios := []string{
		"clean_exit", "exit_code_1", "exit_code_137", "oom", "infinite_loop", "slow_death",
		"panic_after_checkpoint", "sdk_timeout", "fork_bomb", "disk_fill", "network_abuse", "segfault",
	}
	expected := map[loadtest.ErrorAnswer]string{
		loadtest.ErrorAnswerSuccess: "completed",
		loadtest.ErrorAnswerFail:    "dead_letter",
		loadtest.ErrorAnswerHang:    "dead_letter",
		loadtest.ErrorAnswerDrop:    "dead_letter",
	}

	t.Run("LOAD-006 each of the 12 error scenarios ends every run in its expected state", func(t *testing.T) {
		h := setupHarness(t)
		ctx := context.Background()
		secret := processSigningSecret()
		if os.Getenv("LOADTEST_UNSIGNED_DISPATCH") == "true" {
			secret = ""
		}

		byScenario := make(map[string][]string, len(scenarios))
		all := make([]string, 0, runs*len(scenarios))
		for _, sc := range scenarios {
			for i := range runs {
				// Every run calls an endpoint of its own: the health gate of an endpoint that keeps
				// failing holds its later runs, and the outcome of a run would depend on the ones
				// before it.
				slug := fmt.Sprintf("errors-%s-%d", strings.ReplaceAll(sc, "_", "-"), i)
				jobID, err := h.CreateJob(ctx, h.ProjectID, loadtest.JobConfig{
					ProjectID: h.ProjectID, Name: slug, Slug: slug, EndpointURL: h.TestServer.URL("/error-scenario?run=" + slug),
					EndpointSigningSecret: secret, ExecutionMode: "http", MaxAttempts: 1, TimeoutSecs: loadtest.ErrorScenarioTimeoutSecs,
				})
				require.NoError(t, err)
				id, err := h.TriggerJobRun(ctx, h.ProjectID, jobID, map[string]any{"scenario": sc})
				require.NoErrorf(t, err, "trigger %s", sc)
				byScenario[sc] = append(byScenario[sc], id)
				all = append(all, id)
			}
		}
		outcomes, err := h.SettleRuns(ctx, all, settle+time.Duration(loadtest.ErrorScenarioTimeoutSecs)*time.Second)
		require.NoError(t, err)

		counts := make(map[string]map[string]int, len(scenarios))
		for _, sc := range scenarios {
			counts[sc] = map[string]int{}
			for _, id := range byScenario[sc] {
				state := "missing"
				if o, ok := outcomes[id]; ok {
					state = o.Status
				}
				counts[sc][state]++
			}
			want := expected[loadtest.ErrorScenarioAnswer(sc)]
			t.Logf("scenario=%s answer=%s want=%s got=%v", sc, loadtest.ErrorScenarioAnswer(sc), want, counts[sc])
			assert.Equalf(t, map[string]int{want: runs}, counts[sc], "final states of the %s runs", sc)
		}
		assert.NoError(t, h.WriteResult("error_scenarios.json", counts))
	})
}

// TestBackpressureCeiling fills the project's enqueue cap and keeps triggering past it. Past the
// cap a trigger is refused with 429 or 503, never with another error; what was accepted stays
// within the cap and what it refills; and the server's heap stays bounded.
//
// Full size (LOAD-007): LOADTEST_BACKPRESSURE_RATE=2000, LOADTEST_BACKPRESSURE_DURATION=10m.
func TestBackpressureCeiling(t *testing.T) {
	capTokens := settingInt(t, "LOADTEST_BACKPRESSURE_CAP", 200)
	refill := settingInt(t, "LOADTEST_BACKPRESSURE_REFILL", 20)
	rate := settingInt(t, "LOADTEST_BACKPRESSURE_RATE", 200)
	duration := settingDuration(t, "LOADTEST_BACKPRESSURE_DURATION", 30*time.Second)
	heapGrowth := settingFloat(t, "LOADTEST_BACKPRESSURE_HEAP_GROWTH_MB", 256)
	// A process reserves BACKPRESSURE_LOCAL_LEASE_SIZE tokens at a time (32 by default).
	leaseSlack := settingInt(t, "LOADTEST_BACKPRESSURE_LEASE_SLACK", 64)

	t.Run("LOAD-007 past the queue cap triggers get 429 or wait and the heap stays bounded", func(t *testing.T) {
		h := setupHarness(t)
		ctx := context.Background()
		require.NotNil(t, h.Pool, "the cap is set in the database")
		projectID, err := h.CreateProject(ctx, "backpressure")
		require.NoError(t, err)
		// The project's own enqueue bucket, as an operator sets it.
		_, err = h.Pool.Exec(ctx, `INSERT INTO project_rate_limits (project_id, tokens, max_tokens, refill_per_sec)
			VALUES ($1, $2, $2, $3)`, publicid.UUID(projectID), capTokens, refill)
		require.NoError(t, err)
		jobs := map[string]string{}
		require.NoError(t, createSlowJob(ctx, h, projectID, jobs))

		heapBefore, heapKnown, err := h.ServerMetric(ctx, serverHeapMetric)
		require.NoError(t, err)

		ledger := newTriggerLedger()
		var latencies []time.Duration
		var latMu sync.Mutex
		loadCtx, stop := context.WithTimeout(ctx, duration)
		defer stop()
		ticker := time.NewTicker(time.Second / time.Duration(max(rate, 1)))
		sending := tasks.Limit(t, 256)
		began := time.Now()
	send:
		for {
			select {
			case <-loadCtx.Done():
				break send
			case <-ticker.C:
				sending.Go(func() {
					at := time.Now()
					if ledger.trigger(loadCtx, h, projectID, jobs["loadtest-slow-process"], map[string]any{"work_duration": 30}) == nil {
						latMu.Lock()
						latencies = append(latencies, time.Since(at))
						latMu.Unlock()
					}
				})
			}
		}
		ticker.Stop()
		sending.Wait()
		elapsed := time.Since(began)

		heapAfter, _, err := h.ServerMetric(ctx, serverHeapMetric)
		require.NoError(t, err)
		accepted, refused := ledger.snapshot()
		allowed := capTokens + int(float64(refill)*elapsed.Seconds()) + leaseSlack
		t.Logf("sent at %d/s for %s: accepted %d (allowed %d), refused %v, accepted trigger p99 %s; server heap %.0f MB -> %.0f MB (exported: %t)",
			rate, elapsed.Round(time.Second), len(accepted), allowed, refused, p99(latencies), heapBefore/1e6, heapAfter/1e6, heapKnown)
		require.NoError(t, h.WriteResult("backpressure_ceiling.json", map[string]any{
			"accepted": len(accepted), "allowed": allowed, "refused": refused,
			"heap_before_bytes": heapBefore, "heap_after_bytes": heapAfter,
		}))

		for reason, n := range refused {
			assert.Containsf(t, []string{"http_429", "http_503"}, reason, "%d triggers refused with %s past the cap", n, reason)
		}
		assert.Positive(t, refused["http_429"]+refused["http_503"], "a load past the cap must be refused or made to wait")
		assert.LessOrEqual(t, len(accepted), allowed, "runs accepted past the cap")
		if assert.True(t, heapKnown, "the server exports %s", serverHeapMetric) {
			assert.LessOrEqualf(t, (heapAfter-heapBefore)/1e6, heapGrowth, "server heap growth in MB")
		}
	})
}

// serverHeapMetric is the server's live heap, from the Go runtime metrics it exports.
const serverHeapMetric = "go_memstats_heap_alloc_bytes"

func createSlowJob(ctx context.Context, h *loadtest.Harness, projectID string, into map[string]string) error {
	secret := processSigningSecret()
	if os.Getenv("LOADTEST_UNSIGNED_DISPATCH") == "true" {
		secret = ""
	}
	id, err := h.CreateJob(ctx, projectID, loadtest.JobConfig{
		ProjectID: projectID, Name: "Backpressure Slow Process", Slug: "loadtest-slow-process",
		EndpointURL: h.TestServer.URL("/slow-process"), EndpointSigningSecret: secret,
		ExecutionMode: "http", MaxAttempts: 1, TimeoutSecs: 60,
	})
	if err != nil {
		return err
	}
	into["loadtest-slow-process"] = id
	return nil
}

func p99(latencies []time.Duration) time.Duration {
	if len(latencies) == 0 {
		return 0
	}
	sorted := slices.Clone(latencies)
	slices.Sort(sorted)
	return sorted[min(len(sorted)*99/100, len(sorted)-1)]
}
