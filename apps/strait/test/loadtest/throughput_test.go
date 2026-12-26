//go:build loadtest && integration

package loadtest

import (
	"context"
	"fmt"
	"maps"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// P0 pass bar (docs/v2/issues/10-p0-spike-scope.md) and the LOAD rows'
// expected values.
const (
	triggerToStartBar     = 500 * time.Millisecond
	timerWakeBar          = 2 * time.Second
	smokeStartP99Bar      = 3 * time.Second
	smokeErrorRateBar     = 0.05
	ceilingStartP99Bar    = 5 * time.Second
	ceilingErrorRateBar   = 0.01
	ceilingQueueDepthBar  = 10_000
	ceilingDispatchShare  = 0.95
	timerCalibrationItems = 500
	timerBulkCalls        = 4 // the bulk route allows 5 calls a minute; one is the calibration call
	timerBytesPerItem     = 200
	timerMinLead          = 10 * time.Second
	timerWakeExtraTimeout = 60 * time.Second
)

// TestP0QuickValidation is the low rate smoke that runs on pull requests.
//
// The full tier runs with LOADTEST_TIER=full:
//
//	LOADTEST_TIER=full go test -tags loadtest,integration -run '^TestP0' ./test/loadtest/
func TestP0QuickValidation(t *testing.T) {
	tier := p0TierFromEnv()

	t.Run("LOAD-002 quick validation tier keeps trigger to start p99 under 3 s and errors under 5%", func(t *testing.T) {
		stack := startP0Stack(t)
		jobID := stack.createHTTPJob(t, "p0-smoke")

		res := stack.attackTriggers(t, jobID, tier.Smoke)
		latencies, notStarted := stack.startLatencies(res.Samples, tier.DrainTimeout)
		completed := waitRunCount(t, jobID, "completed", len(res.Samples), tier.DrainTimeout)
		start := summarize(latencies)
		errorRate := 1.0
		if res.Requests > 0 {
			errorRate = float64(res.Requests-completed) / float64(res.Requests)
		}

		t.Logf("LOAD-002 %s rate=%d/s for %s: triggers=%d trigger_failures=%d completed=%d not_started=%d error_rate=%.4f start %s",
			tier.Name, tier.Smoke.Rate, tier.Smoke.Duration, res.Requests, res.Failures, completed, notStarted, errorRate, start)
		recordP0Result(t, "load-002-quick-validation", map[string]any{
			"rate_per_sec":     tier.Smoke.Rate,
			"duration_sec":     tier.Smoke.Duration.Seconds(),
			"triggers":         res.Requests,
			"trigger_failures": res.Failures,
			"completed":        completed,
			"not_started":      notStarted,
			"error_rate":       errorRate,
			"start_p50_ms":     ms(start.P50),
			"start_p95_ms":     ms(start.P95),
			"start_p99_ms":     ms(start.P99),
			"start_max_ms":     ms(start.Max),
			"api_p99_ms":       ms(res.APILatency.P99),
		})

		require.Positive(t, res.Requests)
		assert.Less(t, errorRate, smokeErrorRateBar)
		assert.Zero(t, notStarted)
		assert.Less(t, start.P99, smokeStartP99Bar)
		assert.Equal(t, len(res.Samples), completed)
	})
}

// TestP0TriggerToStart measures the time from the trigger call to the first
// call of the job endpoint at each named load (DUR-Q3: 500 ms is the bar on a
// quiet system; each load is named in the result).
func TestP0TriggerToStart(t *testing.T) {
	tier := p0TierFromEnv()
	stack := startP0Stack(t)

	for _, load := range tier.StartLoads {
		name := fmt.Sprintf("LOAD-009 DUR-008 trigger to start p99 under 500 ms at %s load %d per second", load.Name, load.Rate)
		t.Run(name, func(t *testing.T) {
			jobID := stack.createHTTPJob(t, "p0-start-"+load.Name)

			res := stack.attackTriggers(t, jobID, load)
			latencies, notStarted := stack.startLatencies(res.Samples, tier.DrainTimeout)
			start := summarize(latencies)

			t.Logf("LOAD-009 %s %s load rate=%d/s for %s: triggers=%d trigger_failures=%d not_started=%d start %s api_p99=%s",
				tier.Name, load.Name, load.Rate, load.Duration, res.Requests, res.Failures, notStarted, start,
				res.APILatency.P99.Round(time.Millisecond))
			recordP0Result(t, "load-009-trigger-to-start-"+load.Name, map[string]any{
				"load":             load.Name,
				"rate_per_sec":     load.Rate,
				"duration_sec":     load.Duration.Seconds(),
				"triggers":         res.Requests,
				"trigger_failures": res.Failures,
				"not_started":      notStarted,
				"start_p50_ms":     ms(start.P50),
				"start_p95_ms":     ms(start.P95),
				"start_p99_ms":     ms(start.P99),
				"start_max_ms":     ms(start.Max),
				"api_p50_ms":       ms(res.APILatency.P50),
				"api_p99_ms":       ms(res.APILatency.P99),
				"duplicate_calls":  stack.Endpoint.duplicates.Load(),
			})

			require.Positive(t, res.Requests)
			assert.Zero(t, res.Failures)
			assert.Zero(t, notStarted)
			assert.Less(t, start.P99, triggerToStartBar)
		})
	}
}

// ceilingStep is one rate of the LOAD-001 ramp.
type ceilingStep struct {
	Rate          int            `json:"rate_per_sec"`
	Triggers      int            `json:"triggers"`
	Failures      int            `json:"trigger_failures"`
	ErrorRate     float64        `json:"error_rate"`
	DispatchRate  float64        `json:"dispatch_rate_per_sec"`
	QueueDepth    int            `json:"queue_depth_at_end"`
	NotStarted    int            `json:"not_started"`
	Completed     int            `json:"completed"`
	StartP50Ms    float64        `json:"start_p50_ms"`
	StartP99Ms    float64        `json:"start_p99_ms"`
	APIP99Ms      float64        `json:"api_p99_ms"`
	TriggerCodes  map[string]int `json:"trigger_status_codes"`
	Sustained     bool           `json:"sustained"`
	FailingReason string         `json:"failing_reason,omitempty"`
}

// TestP0ThroughputCeiling ramps an open-loop trigger rate. A step is sustained
// when the engine starts runs as fast as they are triggered: dispatch rate at
// least 95% of the offered rate, start p99 under 5 s, errors under 1%, queue
// depth under 10,000, and every run started and completed. The ceiling is the
// highest sustained step, recorded per vCPU.
//
// The test fails when the ceiling per vCPU falls below the floor.
// LOADTEST_BASELINE_RUNS_PER_VCPU overrides the floor (default
// ceilingFloorPerVCPU); compare against the same instance class (E2E-Q1).
func TestP0ThroughputCeiling(t *testing.T) {
	tier := p0TierFromEnv()

	t.Run("LOAD-001 LOAD-003 throughput per vCPU is at least the recorded P0 baseline and the knee crashes no process", func(t *testing.T) {
		// The per-project enqueue token bucket (BACKPRESSURE_DEFAULT_*,
		// 500 per second by default) would cap a one-project ramp at its
		// refill rate. It is raised here so the ramp finds the engine's
		// ceiling; database backpressure stays on.
		stack := startP0Stack(t, map[string]string{
			"BACKPRESSURE_DEFAULT_MAX_TOKENS":     "1000000",
			"BACKPRESSURE_DEFAULT_REFILL_PER_SEC": "1000000",
		})
		jobID := stack.createHTTPJob(t, "p0-ceiling")

		var steps []ceilingStep
		ceiling := 0
		completedBefore := 0
		for _, rate := range tier.CeilingSteps {
			load := p0Load{Name: fmt.Sprintf("ceiling-%d", rate), Rate: rate, Duration: tier.CeilingStepDuration}
			res := stack.attackTriggers(t, jobID, load)
			window := res.Ended.Sub(res.Started)
			dispatched := stack.Endpoint.startedBetween(res.Samples, res.Started, res.Ended)
			queueDepth := countRuns(t, jobID, "queued")
			latencies, notStarted := stack.startLatencies(res.Samples, tier.DrainTimeout)
			completedTotal := waitRunCount(t, jobID, "completed", completedBefore+len(res.Samples), tier.DrainTimeout)
			completed := completedTotal - completedBefore
			completedBefore = completedTotal
			start := summarize(latencies)

			step := ceilingStep{
				Rate:         rate,
				Triggers:     res.Requests,
				Failures:     res.Failures,
				ErrorRate:    float64(res.Requests-completed) / float64(max(res.Requests, 1)),
				DispatchRate: float64(dispatched) / window.Seconds(),
				QueueDepth:   queueDepth,
				NotStarted:   notStarted,
				Completed:    completed,
				StartP50Ms:   ms(start.P50),
				StartP99Ms:   ms(start.P99),
				APIP99Ms:     ms(res.APILatency.P99),
				TriggerCodes: res.Codes,
			}
			step.FailingReason = ceilingFailure(step, start.P99)
			step.Sustained = step.FailingReason == ""
			steps = append(steps, step)

			t.Logf("LOAD-001 %s step rate=%d/s: codes=%v triggers=%d dispatch=%.1f/s queue_depth=%d not_started=%d completed=%d error_rate=%.4f start %s api_p99=%.0fms sustained=%t %s",
				tier.Name, rate, res.Codes, res.Requests, step.DispatchRate, queueDepth, notStarted, completed, step.ErrorRate,
				start, step.APIP99Ms, step.Sustained, step.FailingReason)
			if !step.Sustained {
				break
			}
			ceiling = rate
		}

		perVCPU := float64(ceiling) / float64(runtime.NumCPU())
		recordP0Result(t, "load-001-throughput-ceiling", map[string]any{
			"server_alive_after_ramp":       stack.alive(),
			"ceiling_runs_per_sec":          ceiling,
			"ceiling_runs_per_sec_per_vcpu": perVCPU,
			"step_duration_sec":             tier.CeilingStepDuration.Seconds(),
			"steps":                         steps,
			"duplicate_calls":               stack.Endpoint.duplicates.Load(),
		})
		t.Logf("LOAD-001 %s ceiling=%d runs/s on %d vCPU = %.2f runs/s per vCPU", tier.Name, ceiling, runtime.NumCPU(), perVCPU)

		// LOAD-003: the ramp ends at the knee, the first step that is not sustained, and the
		// server must still be running and healthy after it.
		assert.True(t, stack.alive(), "LOAD-003: the server process died under the ramp")
		assert.True(t, stack.healthy(), "LOAD-003: the server does not answer its health check after the ramp")
		require.Positivef(t, ceiling, "the first step (%d/s) was not sustained", tier.CeilingSteps[0])
		baseline := ceilingFloor(tier, runtime.NumCPU())
		assert.GreaterOrEqualf(t, perVCPU, baseline,
			"LOAD-001 ceiling %d runs/s on %d vCPU is below the floor of %.2f runs/s per vCPU", ceiling, runtime.NumCPU(), baseline)
	})
}

// ceilingFloorPerVCPU is the default LOAD-001 floor: one third of the lowest
// ceiling recorded on a 4 vCPU runner (300 runs/s, 75 per vCPU), so run to run
// variation on a shared runner does not trip it but a collapsed engine does.
const ceilingFloorPerVCPU = 25.0

// ceilingFloor returns the floor in runs per second per vCPU: the
// LOADTEST_BASELINE_RUNS_PER_VCPU override when set, else the default capped by
// what the tier's ramp can reach.
func ceilingFloor(tier p0Tier, vcpus int) float64 {
	if os.Getenv("LOADTEST_BASELINE_RUNS_PER_VCPU") != "" {
		return envFloat("LOADTEST_BASELINE_RUNS_PER_VCPU", ceilingFloorPerVCPU)
	}
	floor := ceilingFloorPerVCPU
	if tier.CeilingFloorCap > 0 {
		floor = min(floor, float64(tier.CeilingFloorCap)/float64(max(vcpus, 1)))
	}
	return floor
}

func ceilingFailure(step ceilingStep, startP99 time.Duration) string {
	switch {
	case step.ErrorRate >= ceilingErrorRateBar:
		return fmt.Sprintf("error rate %.4f >= %.2f", step.ErrorRate, ceilingErrorRateBar)
	case step.NotStarted > 0:
		return fmt.Sprintf("%d runs not started", step.NotStarted)
	case startP99 >= ceilingStartP99Bar:
		return fmt.Sprintf("start p99 %s >= %s", startP99.Round(time.Millisecond), ceilingStartP99Bar)
	case step.QueueDepth >= ceilingQueueDepthBar:
		return fmt.Sprintf("queue depth %d >= %d", step.QueueDepth, ceilingQueueDepthBar)
	case step.DispatchRate < ceilingDispatchShare*float64(step.Rate):
		return fmt.Sprintf("dispatch %.1f/s below %.0f%% of %d/s", step.DispatchRate, ceilingDispatchShare*100, step.Rate)
	default:
		return ""
	}
}

// TestP0TimerWake schedules delayed runs due evenly across a window and
// measures how late each one wakes: the database time its delayed_due ready
// event was written minus its scheduled_at (DUR-Q1: the database clock
// decides). Timers are created through the bulk trigger API ahead of the
// window, so creation cost is not in the lateness.
//
// It runs twice: on an HTTP job, where every woken timer is also dispatched,
// and on a worker-mode job with no worker connected, where woken runs stay
// queued. The second isolates the delayed poller from dispatch load.
func TestP0TimerWake(t *testing.T) {
	tier := p0TierFromEnv()

	t.Run("LOAD-010 timer wake p99 under 2 s at scale with dispatch", func(t *testing.T) {
		runTimerWake(t, tier, "http")
	})
	t.Run("LOAD-010 timer wake p99 under 2 s at scale without dispatch", func(t *testing.T) {
		runTimerWake(t, tier, "worker")
	})
}

func runTimerWake(t *testing.T, tier p0Tier, mode string) {
	t.Helper()
	// The bulk route allows 5 calls a minute, so each call carries a quarter
	// of the timers. Item and body limits are raised for this server only;
	// they do not touch the timer path being measured.
	perCall := max(timerCalibrationItems, (tier.Timers+timerBulkCalls-1)/timerBulkCalls)
	stack := startP0Stack(t, map[string]string{
		"MAX_BULK_TRIGGER_ITEMS": strconv.Itoa(perCall),
		"MAX_REQUEST_BODY_SIZE":  strconv.Itoa(perCall * timerBytesPerItem),
	})
	jobID := stack.createJob(t, "p0-timers-"+mode, mode)

	lead := timerLead(t, stack, tier.Timers, perCall)
	base := time.Now().Add(lead)
	spacing := tier.TimerWindow / time.Duration(tier.Timers)
	dueAt := make([]time.Time, tier.Timers)
	for i := range dueAt {
		dueAt[i] = base.Add(time.Duration(i) * spacing).UTC()
	}

	createStart := time.Now()
	runDue := createTimers(t, stack, jobID, dueAt, perCall)
	createDur := time.Since(createStart)
	require.Lenf(t, runDue, tier.Timers, "every timer must be created")
	require.Truef(t, time.Now().Before(base),
		"creating %d timers took %s, past the %s lead; the first timers would be late from creation",
		tier.Timers, createDur.Round(time.Millisecond), lead)

	windowEnd := base.Add(tier.TimerWindow)
	woke := waitTimerWakes(t, jobID, tier.Timers, time.Until(windowEnd)+timerWakeExtraTimeout)

	wake := make([]time.Duration, 0, len(woke))
	for runID, at := range woke {
		if due, ok := runDue[runID]; ok {
			wake = append(wake, at.Sub(due))
		}
	}
	wakeSum := summarize(wake)

	result := map[string]any{
		"job_mode":    mode,
		"timers":      tier.Timers,
		"window_sec":  tier.TimerWindow.Seconds(),
		"create_sec":  createDur.Seconds(),
		"lead_sec":    lead.Seconds(),
		"woke":        len(woke),
		"wake_p50_ms": ms(wakeSum.P50),
		"wake_p95_ms": ms(wakeSum.P95),
		"wake_p99_ms": ms(wakeSum.P99),
		"wake_max_ms": ms(wakeSum.Max),
	}
	startNote := "no dispatch"
	if mode == "http" {
		samples := make([]triggerSample, 0, len(runDue))
		for runID, due := range runDue {
			samples = append(samples, triggerSample{RunID: runID, SentAt: due})
		}
		startDrain := max(time.Until(windowEnd), 0) + tier.DrainTimeout
		startLateness, notStarted := stack.startLatencies(samples, startDrain)
		startSum := summarize(startLateness)
		result["start_lateness_p50_ms"] = ms(startSum.P50)
		result["start_lateness_p99_ms"] = ms(startSum.P99)
		result["start_lateness_max_ms"] = ms(startSum.Max)
		result["not_started_after_wait"] = notStarted
		startNote = fmt.Sprintf("start lateness %s not_started_after_drain=%d", startSum, notStarted)
	}

	t.Logf("LOAD-010 %s %s job: timers=%d window=%s created_in=%s lead=%s woke=%d wake %s; %s",
		tier.Name, mode, tier.Timers, tier.TimerWindow, createDur.Round(time.Millisecond), lead, len(woke), wakeSum, startNote)
	recordP0Result(t, "load-010-timer-wake-"+mode, result)

	assert.Len(t, woke, tier.Timers)
	assert.Less(t, wakeSum.P99, timerWakeBar)
}

// timerLead estimates how long creating n timers takes from one timed bulk
// call of timerCalibrationItems on a separate job (due in an hour, so they
// never fire during the test), and returns a lead that leaves room for it.
func timerLead(t *testing.T, stack *p0Stack, n, perCall int) time.Duration {
	t.Helper()
	calJob := stack.createJob(t, "p0-timer-calibration", "worker")
	far := time.Now().Add(time.Hour).UTC()
	due := make([]time.Time, timerCalibrationItems)
	for i := range due {
		due[i] = far
	}
	start := time.Now()
	createTimers(t, stack, calJob, due, timerCalibrationItems)
	perItem := time.Since(start) / timerCalibrationItems
	// Calls run in parallel, so creation takes about one call of perCall
	// items; the factor covers contention between the parallel calls.
	estimate := perItem * time.Duration(min(n, perCall)) * timerBulkCalls / 2
	return max(timerMinLead, estimate*2+5*time.Second)
}

// createTimers creates one delayed run per due time through the bulk trigger
// API and returns each run's due time by run ID.
func createTimers(t *testing.T, stack *p0Stack, jobID string, due []time.Time, perCall int) map[string]time.Time {
	t.Helper()
	type bulkItem struct {
		Payload     map[string]any `json:"payload"`
		ScheduledAt time.Time      `json:"scheduled_at"`
	}
	type bulkResponse struct {
		Results []struct {
			ID string `json:"id"`
		} `json:"results"`
	}

	chunks := make([][]time.Time, 0, len(due)/perCall+1)
	for i := 0; i < len(due); i += perCall {
		chunks = append(chunks, due[i:min(i+perCall, len(due))])
	}
	results := make([]map[string]time.Time, len(chunks))
	// A failed call stops no other one, so the error names every chunk that is missing.
	_, err := tick.RunAll(t.Context(), timerBulkCalls, func(_ context.Context, g *tick.Group) (tick.None, error) {
		for ci, chunk := range chunks {
			g.Go("create timers", func(context.Context) (tick.None, error) {
				items := make([]bulkItem, len(chunk))
				for i, at := range chunk {
					items[i] = bulkItem{Payload: map[string]any{"timer": i}, ScheduledAt: at}
				}
				var resp bulkResponse
				if err := stack.doUnscopedErr(http.MethodPost, "/v2/jobs/"+jobID+"/bulk-trigger", map[string]any{"items": items}, &resp); err != nil {
					return tick.None{}, err
				}
				out := make(map[string]time.Time, len(chunk))
				for i, r := range resp.Results {
					if i < len(chunk) && r.ID != "" {
						out[r.ID] = chunk[i]
					}
				}
				results[ci] = out
				return tick.None{}, nil
			})
		}
		return tick.None{}, nil
	})
	require.NoError(t, err)

	all := make(map[string]time.Time, len(due))
	for _, r := range results {
		maps.Copy(all, r)
	}
	return all
}

// waitTimerWakes waits until want delayed runs of the job were queued,
// then returns each run's wake time on the database clock.
func waitTimerWakes(t *testing.T, jobID string, want int, timeout time.Duration) map[string]time.Time {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(timeout)
	for {
		var n int
		err := testEnv.DB.Pool.QueryRow(ctx, `
			SELECT COUNT(*)
			FROM run_events e
			JOIN runs r ON r.id = e.run_id
			WHERE r.definition_id = $1 AND e.type = 'state_changed'
			  AND e.data->>'from' = 'scheduled' AND e.data->>'to' = 'queued'`, jobID).Scan(&n)
		require.NoError(t, err)
		if n >= want || time.Now().After(deadline) {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}

	rows, err := testEnv.DB.Pool.Query(ctx, `
		SELECT e.run_id, MIN(e.created_at)
		FROM run_events e
		JOIN runs r ON r.id = e.run_id
		WHERE r.definition_id = $1 AND e.type = 'state_changed'
		  AND e.data->>'from' = 'scheduled' AND e.data->>'to' = 'queued'
		GROUP BY e.run_id`, jobID)
	require.NoError(t, err)
	defer rows.Close()
	woke := make(map[string]time.Time, want)
	for rows.Next() {
		var runID string
		var at time.Time
		require.NoError(t, rows.Scan(&runID, &at))
		woke[runID] = at
	}
	require.NoError(t, rows.Err())
	return woke
}
