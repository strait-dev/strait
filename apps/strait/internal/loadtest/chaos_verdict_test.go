//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// passingResult is a result that meets every shared check: runs accepted,
// none lost or repeated, the API healthy, and progress after the fault.
func passingResult(scenario string) ChaosResult {
	return ChaosResult{
		Scenario:                scenario,
		Accepted:                1000,
		Recovered:               1000,
		Completed:               1000,
		HealthyAfter:            true,
		ProgressAfterClear:      true,
		ProgressDuringFault:     10,
		FaultDuration:           10 * time.Second,
		FirstProgressAfterClear: 2 * time.Second,
		LastFinishAfterClear:    40 * time.Second,
		LastFinishAfterStart:    50 * time.Second,
	}
}

func TestChaosVerdict(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		scenario string
		mutate   func(r *ChaosResult)
		// want is a substring of the one expected violation; empty means pass.
		want string
	}{
		{
			name:     "DUR-098 worker_sigkill passes with zero lost runs inside 5 minutes",
			scenario: "worker_sigkill",
		},
		{
			name:     "DUR-098 worker_sigkill fails when one accepted run is lost",
			scenario: "worker_sigkill",
			mutate: func(r *ChaosResult) {
				r.Lost = 1
				r.LostRunIDs = []string{"run-lost"}
			},
			want: "1 of 1000 accepted runs lost",
		},
		{
			name:     "DUR-098 worker_sigkill allows a repeat after a hard kill mid-call",
			scenario: "worker_sigkill",
			mutate:   func(r *ChaosResult) { r.Repeated = 3 },
		},
		{
			name:     "DUR-098 worker_sigkill fails when the last run ends more than 5 minutes after restart",
			scenario: "worker_sigkill",
			mutate:   func(r *ChaosResult) { r.LastFinishAfterClear = 6 * time.Minute },
			want:     "after the fault cleared, over 5m0s",
		},
		{
			name:     "DUR-099 database_failover fails when downtime exceeds 30 s",
			scenario: "database_failover",
			mutate:   func(r *ChaosResult) { r.FirstProgressAfterClear = 25 * time.Second },
			want:     "downtime 35s exceeds 30s",
		},
		{
			name:     "DUR-072 database_failover fails on a repeated delivery",
			scenario: "database_failover",
			mutate:   func(r *ChaosResult) { r.Repeated = 1 },
			want:     "1 runs were delivered to the endpoint more than once",
		},
		{
			name:     "DUR-072 database_failover fails when no run completes after the primary returns",
			scenario: "database_failover",
			mutate:   func(r *ChaosResult) { r.ProgressAfterClear = false },
			want:     "no run completed after the fault cleared",
		},
		{
			name:     "DUR-100 redis_total_failure passes when realtime resumes inside 10 s",
			scenario: "redis_total_failure",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{RealtimeResumed: true, RealtimeResume: 3 * time.Second}
			},
		},
		{
			name:     "DUR-100 redis_total_failure fails when realtime resumes after 10 s",
			scenario: "redis_total_failure",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{RealtimeResumed: true, RealtimeResume: 12 * time.Second}
			},
			want: "realtime resumed 12s after the fault cleared, over 10s",
		},
		{
			name:     "DUR-100 redis_total_failure fails when realtime never resumes",
			scenario: "redis_total_failure",
			want:     "realtime did not resume",
		},
		{
			name:     "DUR-067 redis_total_failure fails when no run completes while Redis is down",
			scenario: "redis_total_failure",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{RealtimeResumed: true, RealtimeResume: time.Second}
				r.ProgressDuringFault = 0
			},
			want: "no run completed while the fault was on",
		},
		{
			name:     "DUR-101 connection_pool_exhaustion fails when the API is unhealthy after the pressure",
			scenario: "connection_pool_exhaustion",
			mutate:   func(r *ChaosResult) { r.HealthyAfter = false },
			want:     "API not healthy after the fault",
		},
		{
			name:     "DUR-073 connection_pool_exhaustion fails when recovery after the pressure exceeds 30 s",
			scenario: "connection_pool_exhaustion",
			mutate:   func(r *ChaosResult) { r.FirstProgressAfterClear = 31 * time.Second },
			want:     "first completed run 31s after the fault cleared exceeds 30s",
		},
		{
			name:     "DUR-073 connection_pool_exhaustion counts refused triggers as backpressure, not lost runs",
			scenario: "connection_pool_exhaustion",
			mutate: func(r *ChaosResult) {
				r.Rejected = 500
				r.RejectedBy = map[string]int64{"http_429": 200, "http_503": 300}
			},
		},
		{
			name:     "DUR-102 run_event_flood passes when every event lands",
			scenario: "run_event_flood",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{FloodEvents: 10_000_000, FloodEventsStored: 10_000_000}
			},
		},
		{
			name:     "DUR-102 run_event_flood fails on a partial insert",
			scenario: "run_event_flood",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{FloodEvents: 10_000_000, FloodEventsStored: 9_999_999}
			},
			want: "stored 9999999 of 10000000 events",
		},
		{
			name:     "DUR-075 run_event_flood passes on a graceful insert error that stored nothing",
			scenario: "run_event_flood",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{FloodEvents: 10_000_000, FloodInsertError: "could not extend file"}
			},
		},
		{
			name:     "DUR-075 run_event_flood fails when runs stop completing during the flood",
			scenario: "run_event_flood",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{FloodEvents: 10, FloodEventsStored: 10}
				r.ProgressDuringFault = 0
			},
			want: "no run completed while the fault was on",
		},
		{
			name:     "DUR-102 disk_full passes when writes are refused on a full disk and nothing is corrupt",
			scenario: "disk_full",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{DiskFilledBytes: 1 << 30, DiskFullError: "No space left on device", CorruptionChecked: true}
			},
		},
		{
			name:     "DUR-102 disk_full fails when no write was refused, so the disk was not full",
			scenario: "disk_full",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{DiskFilledBytes: 1 << 30, DiskFullError: "No space left on device", CorruptionChecked: true}
				r.Measurements.DiskFullError = ""
			},
			want: "no write was refused for lack of space",
		},
		{
			name:     "DUR-102 disk_full fails when the corruption check finds damage",
			scenario: "disk_full",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{DiskFilledBytes: 1 << 30, DiskFullError: "No space left on device", CorruptionChecked: true}
				r.Measurements.CorruptionError = "heap table damaged"
			},
			want: "corruption check failed: heap table damaged",
		},
		{
			name:     "DUR-102 disk_full fails when the corruption check did not run",
			scenario: "disk_full",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{DiskFilledBytes: 1 << 30, DiskFullError: "No space left on device", CorruptionChecked: true}
				r.Measurements.CorruptionChecked = false
			},
			want: "corruption was not checked",
		},
		{
			name:     "DUR-102 disk_full fails when the engine crashed on the full disk",
			scenario: "disk_full",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{DiskFilledBytes: 1 << 30, DiskFullError: "No space left on device", CorruptionChecked: true}
				r.Measurements.EngineRestarts = 2
			},
			want: "the engine restarted 2 times",
		},
		{
			name:     "DUR-102 disk_full fails when runs take more than 30 s to resume",
			scenario: "disk_full",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{DiskFilledBytes: 1 << 30, DiskFullError: "No space left on device", CorruptionChecked: true}
				r.FirstProgressAfterClear = 31 * time.Second
			},
			want: "first completed run 31s after the fault cleared exceeds 30s",
		},
		{
			name:     "DUR-103 clock_skew fails when a future-dated run is delivered early",
			scenario: "clock_skew",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{SkewRowsInserted: 100, SkewRowsSurvived: 100, SkewRowsDispatched: 1}
			},
			want: "1 future-dated runs were delivered before they were due",
		},
		{
			name:     "DUR-091 clock_skew fails when the reaper deletes a future-dated run",
			scenario: "clock_skew",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{SkewRowsInserted: 100, SkewRowsSurvived: 99}
			},
			want: "expected 100 future-dated rows to survive, found 99",
		},
		{
			name:     "DUR-104 cascading_failure fails when the last run ends more than 10 minutes after the fault",
			scenario: "cascading_failure",
			mutate:   func(r *ChaosResult) { r.LastFinishAfterStart = 11 * time.Minute },
			want:     "after the fault started, over 10m0s",
		},
		{
			name:     "DUR-104 cascading_failure fails when the chaos action fails",
			scenario: "cascading_failure",
			mutate:   func(r *ChaosResult) { r.Error = "killing redis: exit status 1" },
			want:     "chaos action failed: killing redis",
		},
		{
			name:     "DUR-074 advisory_lock_hold passes when the leader is back inside 45 s",
			scenario: "advisory_lock_hold",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{LeaderRecovered: true, LeaderRecovery: 20 * time.Second}
			},
		},
		{
			name:     "DUR-074 advisory_lock_hold fails when the reaper runs while another session holds its lock",
			scenario: "advisory_lock_hold",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{LeaderCyclesWhileHeld: 2, LeaderRecovered: true, LeaderRecovery: time.Second}
			},
			want: "reaper ran 2 cycles while another session held its leader lock",
		},
		{
			name:     "DUR-074 advisory_lock_hold fails when the leader is back after 45 s",
			scenario: "advisory_lock_hold",
			mutate: func(r *ChaosResult) {
				r.Measurements = ChaosMeasurements{LeaderRecovered: true, LeaderRecovery: 50 * time.Second}
			},
			want: "reaper ran again 50s after the lock holder died, over 45s",
		},
		{
			name:     "DUR-075 run_event_flood fails when an accepted run ends failed",
			scenario: "run_event_flood",
			mutate: func(r *ChaosResult) {
				r.Completed = 999
				r.EndedNotCompleted = 1
				r.EndedBy = map[string]int64{"completed": 999, "failed": 1}
			},
			want: "1 of 1000 accepted runs ended without completing",
		},
		{
			name:     "DUR-098 worker_sigkill allows a run that ended failed after a hard kill mid-call",
			scenario: "worker_sigkill",
			mutate: func(r *ChaosResult) {
				r.Completed = 999
				r.EndedNotCompleted = 1
			},
		},
		{
			name:     "DUR-105 a scenario with no accepted run fails instead of passing empty",
			scenario: "run_event_flood",
			mutate: func(r *ChaosResult) {
				*r = ChaosResult{Scenario: "run_event_flood", HealthyAfter: true, ProgressDuringFault: 1}
			},
			want: "no trigger was accepted",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			exp, ok := chaosExpectations[tc.scenario]
			require.True(t, ok, "scenario %q has no expectation", tc.scenario)

			r := passingResult(tc.scenario)
			if tc.mutate != nil {
				tc.mutate(&r)
			}
			got := evaluateChaos(exp, r)
			if tc.want == "" {
				assert.Empty(t, got)
				return
			}
			require.Len(t, got, 1, "violations: %v", got)
			assert.Contains(t, got[0], tc.want)
		})
	}
}

func TestDUR105_EveryChaosScenarioHasAnExpectation(t *testing.T) {
	t.Parallel()

	names := make(map[string]bool)
	for _, s := range AllChaosScenarios() {
		names[s.Name] = true
		_, ok := chaosExpectations[s.Name]
		assert.True(t, ok, "scenario %q has no expectation", s.Name)
	}
	for name := range chaosExpectations {
		assert.True(t, names[name], "expectation %q has no scenario", name)
	}
}

func TestSummarizeOutcomes(t *testing.T) {
	t.Parallel()

	faultStart := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	faultCleared := faultStart.Add(30 * time.Second)
	at := func(d time.Duration) time.Time { return faultStart.Add(d) }

	t.Run("DUR-098 a run with no row or no terminal state counts as lost", func(t *testing.T) {
		t.Parallel()
		accepted := []string{"done", "missing", "stuck"}
		outcomes := map[string]RunOutcome{
			"done":  {Status: "completed", FinishedAt: at(40 * time.Second)},
			"stuck": {Status: "running"},
		}
		s := summarizeOutcomes(accepted, outcomes, nil, faultStart, faultCleared)
		assert.EqualValues(t, 2, s.Lost)
		assert.Equal(t, []string{"missing", "stuck"}, s.LostIDs)
		assert.EqualValues(t, 1, s.Completed)
	})

	t.Run("DUR-098 a run the endpoint received twice counts as repeated", func(t *testing.T) {
		t.Parallel()
		accepted := []string{"once", "twice"}
		outcomes := map[string]RunOutcome{
			"once":  {Status: "completed", FinishedAt: at(time.Second)},
			"twice": {Status: "completed", FinishedAt: at(2 * time.Second)},
		}
		counts := map[string]int64{"once": 1, "twice": 2}
		s := summarizeOutcomes(accepted, outcomes, func(id string) int64 { return counts[id] }, faultStart, faultCleared)
		assert.EqualValues(t, 1, s.Repeated)
		assert.Zero(t, s.Lost)
	})

	t.Run("DUR-099 progress is measured from the fault window", func(t *testing.T) {
		t.Parallel()
		accepted := []string{"before", "during", "after1", "after2", "dead"}
		outcomes := map[string]RunOutcome{
			"before": {Status: "completed", FinishedAt: at(-time.Second)},
			"during": {Status: "completed", FinishedAt: at(10 * time.Second)},
			"after1": {Status: "completed", FinishedAt: at(37 * time.Second)},
			"after2": {Status: "completed", FinishedAt: at(34 * time.Second)},
			"dead":   {Status: "dead_letter", FinishedAt: at(90 * time.Second)},
		}
		s := summarizeOutcomes(accepted, outcomes, nil, faultStart, faultCleared)
		assert.Zero(t, s.Lost)
		assert.EqualValues(t, 4, s.Completed)
		assert.EqualValues(t, 1, s.EndedNotCompleted)
		assert.Equal(t, map[string]int64{"completed": 4, "dead_letter": 1}, s.EndedBy)
		assert.EqualValues(t, 1, s.ProgressDuringFault)
		assert.True(t, s.ProgressAfterClear)
		assert.Equal(t, 4*time.Second, s.FirstProgressAfterClear)
		assert.Equal(t, 90*time.Second, s.LastFinishAfterStart)
		assert.Equal(t, 60*time.Second, s.LastFinishAfterClear)
	})

	t.Run("DUR-104 no completion after the fault clears is reported", func(t *testing.T) {
		t.Parallel()
		accepted := []string{"before"}
		outcomes := map[string]RunOutcome{"before": {Status: "completed", FinishedAt: at(-time.Second)}}
		s := summarizeOutcomes(accepted, outcomes, nil, faultStart, faultCleared)
		assert.False(t, s.ProgressAfterClear)
	})
}

func TestDUR098_DispatchLedgerCountsDeliveriesPerRun(t *testing.T) {
	t.Parallel()

	ts := NewTestServer(0, WithUnsignedDispatch())
	handler := ts.srv.Handler
	deliver := func(runID string) {
		req := httptest.NewRequest(http.MethodPost, "/fast-echo", strings.NewReader(`{}`))
		req.Header.Set("X-Run-Id", runID)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		require.Equal(t, http.StatusOK, rec.Code)
	}

	deliver("before-ledger")
	ts.StartDispatchLedger()
	deliver("run-a")
	deliver("run-a")
	deliver("run-b")

	assert.Zero(t, ts.DispatchCount("before-ledger"), "deliveries before the ledger starts are not counted")
	assert.EqualValues(t, 2, ts.DispatchCount("run-a"))
	assert.EqualValues(t, 1, ts.DispatchCount("run-b"))

	ts.StartDispatchLedger()
	assert.Zero(t, ts.DispatchCount("run-a"), "starting the ledger again drops earlier counts")
	ts.StopDispatchLedger()
	deliver("run-c")
	assert.Zero(t, ts.DispatchCount("run-c"))
}

func TestDUR101_TriggerRejectReasonSeparatesBackpressure(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "http_429", triggerRejectReason(&TriggerStatusError{StatusCode: http.StatusTooManyRequests}))
	assert.Equal(t, "http_503", triggerRejectReason(fmt.Errorf("wrapped: %w", &TriggerStatusError{StatusCode: http.StatusServiceUnavailable})))
	assert.Equal(t, "timeout", triggerRejectReason(fmt.Errorf("triggering job: %w", context.DeadlineExceeded)))
	assert.Equal(t, "transport", triggerRejectReason(errors.New("connection refused")))
}

func TestTriggerJobRunReturnsTheAcceptedRunID(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/jobs/job-ok/trigger":
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"run-123","status":"queued"}`))
		case "/v1/jobs/job-busy/trigger":
			w.WriteHeader(http.StatusTooManyRequests)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	h := NewHarness(HarnessConfig{StraitURL: srv.URL, InternalSecret: "secret"})
	runID, err := h.TriggerJobRun(t.Context(), "p", "job-ok", map[string]any{})
	require.NoError(t, err)
	assert.Equal(t, "run-123", runID)

	_, err = h.TriggerJobRun(t.Context(), "p", "job-busy", map[string]any{})
	var statusErr *TriggerStatusError
	require.ErrorAs(t, err, &statusErr)
	assert.Equal(t, http.StatusTooManyRequests, statusErr.StatusCode)
}

func TestDUR100_WaitRunStreamEventNeedsADataFrame(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		switch r.URL.Path {
		case "/v1/runs/live/stream":
			_, _ = w.Write([]byte(": keepalive\n\ndata: {\"type\":\"status_change\"}\n\n"))
		case "/v1/runs/broken/stream":
			_, _ = w.Write([]byte("event: error\ndata: {\"error\":\"failed to subscribe\"}\n\n"))
		case "/v1/runs/quiet/stream":
			_, _ = w.Write([]byte(": keepalive\n\n"))
		default:
			w.WriteHeader(http.StatusGone)
		}
	}))
	t.Cleanup(srv.Close)

	h := NewHarness(HarnessConfig{StraitURL: srv.URL, InternalSecret: "secret"})
	require.NoError(t, h.WaitRunStreamEvent(t.Context(), "p", "live"))

	err := h.WaitRunStreamEvent(t.Context(), "p", "broken")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to subscribe")

	err = h.WaitRunStreamEvent(t.Context(), "p", "quiet")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "closed before an event")

	err = h.WaitRunStreamEvent(t.Context(), "p", "finished")
	require.Error(t, err)
	assert.Contains(t, err.Error(), "status 410")
}

func TestDUR074_ParseReaperCyclesSumsStaleRunPasses(t *testing.T) {
	t.Parallel()

	metrics := strings.Join([]string{
		`# HELP strait_reaper_operations_total Total reaper operations by operation and status`,
		`# TYPE strait_reaper_operations_total counter`,
		`strait_reaper_operations_total{operation="reap_stale",otel_scope_name="strait",status="success"} 7`,
		`strait_reaper_operations_total{operation="reap_stale",otel_scope_name="strait",status="error"} 1`,
		`strait_reaper_operations_total{operation="reap_expired",otel_scope_name="strait",status="success"} 9`,
		`strait_reaper_records_deleted_total{type="run"} 4`,
	}, "\n")
	n, err := parseReaperCycles(strings.NewReader(metrics))
	require.NoError(t, err)
	assert.EqualValues(t, 8, n)

	n, err = parseReaperCycles(strings.NewReader("# no reaper yet\n"))
	require.NoError(t, err)
	assert.Zero(t, n)
}

func TestDUR098_ScenarioWithoutDispatchLedgerFailsInsteadOfCountingNoRepeats(t *testing.T) {
	t.Parallel()

	ce := NewChaosEngine(&Harness{}, 1, "project", "job")
	r := ce.RunScenario(context.Background(), ChaosScenario{Name: "worker_sigkill"})

	assert.Equal(t, "FAIL", r.Verdict)
	require.Len(t, r.Violations, 1)
	assert.Contains(t, r.Violations[0], "cannot be counted")
}
