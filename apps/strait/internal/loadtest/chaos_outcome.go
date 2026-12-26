//go:build loadtest

package loadtest

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"strait/internal/publicid"
)

// chaosRunStatuses lists the run statuses that end a run. It mirrors
// domain.RunStateName.IsFinal so the verdict does not depend on the API.
var chaosRunStatuses = map[string]bool{
	"completed":   true,
	"failed":      true,
	"timed_out":   true,
	"canceled":    true,
	"expired":     true,
	"dead_letter": true,
}

// chaosLedger records every trigger a chaos scenario sends: the run IDs the
// API accepted and the reasons the others were refused. A refused trigger is
// not a lost run; the caller saw the error and can retry.
type chaosLedger struct {
	mu       sync.Mutex
	accepted []string
	rejected map[string]int64
}

func newChaosLedger() *chaosLedger {
	return &chaosLedger{rejected: make(map[string]int64)}
}

func (l *chaosLedger) accept(runID string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.accepted = append(l.accepted, runID)
	l.mu.Unlock()
}

func (l *chaosLedger) reject(reason string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.rejected[reason]++
	l.mu.Unlock()
}

func (l *chaosLedger) acceptedCount() int64 {
	if l == nil {
		return 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return int64(len(l.accepted))
}

// snapshot returns copies of the accepted run IDs and the refusal counts.
func (l *chaosLedger) snapshot() (accepted []string, refusals map[string]int64) {
	if l == nil {
		return nil, map[string]int64{}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.accepted...), maps.Clone(l.rejected)
}

// triggerRejectReason classifies a failed trigger for the result's refusal
// counts: an HTTP status (backpressure shows as http_429 or http_503), a
// client timeout, or a transport error such as a refused connection.
func triggerRejectReason(err error) string {
	var statusErr *TriggerStatusError
	switch {
	case errors.As(err, &statusErr):
		return "http_" + strconv.Itoa(statusErr.StatusCode)
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	default:
		return "transport"
	}
}

// RunOutcome is the state of one run as Postgres records it.
type RunOutcome struct {
	Status     string
	FinishedAt time.Time
}

// RunOutcomes reads the current state of the given runs from Postgres, keyed by the id the
// caller gave: the API's public id or the UUID of the row. A run that is missing from the
// result has no row.
func (h *Harness) RunOutcomes(ctx context.Context, runIDs []string) (map[string]RunOutcome, error) {
	if h.Pool == nil {
		return nil, errors.New("run outcomes need a database pool")
	}
	const chunk = 5000
	out := make(map[string]RunOutcome, len(runIDs))
	for start := 0; start < len(runIDs); start += chunk {
		given := runIDs[start:min(start+chunk, len(runIDs))]
		asGiven := make(map[string]string, len(given))
		ids := make([]string, len(given))
		for i, id := range given {
			ids[i] = publicid.UUID(id)
			asGiven[ids[i]] = id
		}
		rows, err := h.Pool.Query(ctx,
			`SELECT id::text, state, finished_at FROM runs WHERE id = ANY($1::uuid[])`, ids)
		if err != nil {
			return nil, fmt.Errorf("query run outcomes: %w", err)
		}
		for rows.Next() {
			var (
				id         string
				status     string
				finishedAt *time.Time
			)
			if err := rows.Scan(&id, &status, &finishedAt); err != nil {
				rows.Close()
				return nil, fmt.Errorf("scan run outcome: %w", err)
			}
			o := RunOutcome{Status: status}
			if finishedAt != nil {
				o.FinishedAt = *finishedAt
			}
			out[asGiven[id]] = o
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, fmt.Errorf("read run outcomes: %w", err)
		}
	}
	return out, nil
}

// Healthy reports whether the Strait API answers its health check.
func (h *Harness) Healthy(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.Config.StraitURL+"/health", http.NoBody)
	if err != nil {
		return fmt.Errorf("creating health request: %w", err)
	}
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("health check: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("health check returned status %d", resp.StatusCode)
	}
	return nil
}

// reaperCyclesMetric is the Prometheus counter the reaper bumps once per
// stale-run pass, which runs once per leader cycle.
const reaperCyclesMetric = "strait_reaper_operations_total"

// ReaperCycles reads the number of reaper leader cycles from the Strait
// metrics endpoint. It returns 0 before the first cycle.
func (h *Harness) ReaperCycles(ctx context.Context) (int64, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.Config.StraitURL+"/metrics", http.NoBody)
	if err != nil {
		return 0, fmt.Errorf("creating metrics request: %w", err)
	}
	req.Header.Set("X-Internal-Secret", h.Config.InternalSecret)
	resp, err := h.httpClient.Do(req)
	if err != nil {
		return 0, fmt.Errorf("fetching metrics: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return 0, fmt.Errorf("metrics returned status %d", resp.StatusCode)
	}
	return parseReaperCycles(resp.Body)
}

func parseReaperCycles(r io.Reader) (int64, error) {
	var total float64
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for scanner.Scan() {
		line := scanner.Text()
		if !strings.HasPrefix(line, reaperCyclesMetric+"{") || !strings.Contains(line, `operation="reap_stale"`) {
			continue
		}
		end := strings.LastIndex(line, "}")
		fields := strings.Fields(line[end+1:])
		if len(fields) == 0 {
			return 0, fmt.Errorf("metric line without a value: %q", line)
		}
		v, err := strconv.ParseFloat(fields[0], 64)
		if err != nil {
			return 0, fmt.Errorf("parse metric value %q: %w", fields[0], err)
		}
		total += v
	}
	if err := scanner.Err(); err != nil {
		return 0, fmt.Errorf("read metrics: %w", err)
	}
	return int64(total), nil
}

// WaitRunStreamEvent opens the run's SSE stream and returns when the first
// data frame arrives. Run events reach the stream through Redis pub/sub, so a
// frame proves the realtime path works end to end.
func (h *Harness) WaitRunStreamEvent(ctx context.Context, projectID, runID string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, h.Config.StraitURL+"/v2/runs/"+runID+"/stream", http.NoBody)
	if err != nil {
		return fmt.Errorf("creating stream request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("X-Internal-Secret", h.Config.InternalSecret)
	req.Header.Set("X-Project-Id", projectID)

	// The shared client has a whole-request timeout that would cut a stream;
	// the caller's context bounds this request instead.
	client := &http.Client{Transport: h.httpClient.Transport}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("opening run stream: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return fmt.Errorf("run stream returned status %d", resp.StatusCode)
	}

	errorEvent := false
	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		switch {
		case line == "event: error":
			errorEvent = true
		case strings.HasPrefix(line, "data:"):
			if errorEvent {
				return fmt.Errorf("run stream sent an error: %s", strings.TrimSpace(strings.TrimPrefix(line, "data:")))
			}
			return nil
		}
	}
	if err := scanner.Err(); err != nil {
		return fmt.Errorf("reading run stream: %w", err)
	}
	return errors.New("run stream closed before an event")
}

// outcomeSummary is what the database and the endpoint ledger say about the
// runs a scenario's triggers created.
type outcomeSummary struct {
	Lost                    int64
	LostIDs                 []string
	Completed               int64
	EndedNotCompleted       int64
	EndedBy                 map[string]int64
	Repeated                int64
	ProgressDuringFault     int64
	ProgressAfterClear      bool
	FirstProgressAfterClear time.Duration
	LastFinishAfterStart    time.Duration
	LastFinishAfterClear    time.Duration
}

// maxLostIDsReported caps the lost run IDs kept in a result for follow-up.
const maxLostIDsReported = 20

// summarizeOutcomes counts lost, ended, and repeated runs. A run is lost when
// it has no row or is not in a terminal state. A run is repeated when the
// endpoint saw it more than once. Progress is a completed run's finish time
// relative to the fault window.
func summarizeOutcomes(accepted []string, outcomes map[string]RunOutcome, dispatches func(string) int64, faultStart, faultCleared time.Time) outcomeSummary {
	s := outcomeSummary{EndedBy: make(map[string]int64)}
	var firstAfterClear, last time.Time
	for _, id := range accepted {
		if dispatches != nil && dispatches(id) > 1 {
			s.Repeated++
		}
		o, ok := outcomes[id]
		if !ok || !chaosRunStatuses[o.Status] {
			s.Lost++
			if len(s.LostIDs) < maxLostIDsReported {
				s.LostIDs = append(s.LostIDs, id)
			}
			continue
		}
		s.EndedBy[o.Status]++
		if o.Status != "completed" {
			s.EndedNotCompleted++
		}
		if o.FinishedAt.IsZero() {
			continue
		}
		if o.FinishedAt.After(last) {
			last = o.FinishedAt
		}
		if o.Status != "completed" {
			continue
		}
		s.Completed++
		if !faultStart.IsZero() && !o.FinishedAt.Before(faultStart) && (faultCleared.IsZero() || o.FinishedAt.Before(faultCleared)) {
			s.ProgressDuringFault++
		}
		if !faultCleared.IsZero() && !o.FinishedAt.Before(faultCleared) && (firstAfterClear.IsZero() || o.FinishedAt.Before(firstAfterClear)) {
			firstAfterClear = o.FinishedAt
		}
	}
	if !firstAfterClear.IsZero() {
		s.ProgressAfterClear = true
		s.FirstProgressAfterClear = firstAfterClear.Sub(faultCleared)
	}
	if !last.IsZero() {
		if !faultStart.IsZero() {
			s.LastFinishAfterStart = max(last.Sub(faultStart), 0)
		}
		if !faultCleared.IsZero() {
			s.LastFinishAfterClear = max(last.Sub(faultCleared), 0)
		}
	}
	return s
}

// chaosExpectation is the outcome a scenario must prove, beyond the checks
// every scenario shares (no lost run, a healthy API, progress after the
// fault). A zero bound is not checked.
type chaosExpectation struct {
	// allowRepeats accepts a second delivery of a run. Only scenarios that
	// hard-kill the engine mid-call allow it: delivery is at least once.
	allowRepeats bool
	// needAllCompleted requires every accepted run to end completed. A scenario
	// that kills the engine or the database mid-call leaves it off, because a
	// run in flight may legitimately end failed or crashed. The pool exhaustion
	// scenario leaves it off too: a run that cannot get a connection ends
	// crashed, system_failed, or dead_letter today (reported in EndedBy, not
	// judged). The other scenarios do not stop a dispatch, so any run that ends
	// another way is a defect.
	needAllCompleted bool
	// maxDowntime bounds fault start to the first run completed after the
	// fault clears.
	maxDowntime time.Duration
	// maxFirstProgressAfterClear bounds fault clear to the first completed run.
	maxFirstProgressAfterClear time.Duration
	// maxLastFinishAfterClear bounds fault clear to the last accepted run
	// reaching a terminal state.
	maxLastFinishAfterClear time.Duration
	// maxLastFinishAfterStart bounds fault start to the last accepted run
	// reaching a terminal state.
	maxLastFinishAfterStart time.Duration
	// maxRealtimeResume bounds Redis coming back to the first run stream event.
	maxRealtimeResume time.Duration
	// maxLeaderRecovery bounds a dead lock holder to the next reaper cycle.
	maxLeaderRecovery time.Duration
	// needProgressDuringFault requires runs to complete while the fault is on.
	needProgressDuringFault bool
	// needFullDisk requires a write refused for lack of space, a clean
	// corruption check after it, and an engine that never restarted.
	needFullDisk bool
}

// chaosExpectations holds each scenario's pass bar. The bounds come from the
// scenario descriptions in AllChaosScenarios.
var chaosExpectations = map[string]chaosExpectation{
	"worker_sigkill": {
		allowRepeats:            true,
		maxLastFinishAfterClear: 5 * time.Minute,
	},
	"database_failover": {
		maxDowntime: 30 * time.Second,
	},
	"redis_total_failure": {
		needAllCompleted:        true,
		maxRealtimeResume:       10 * time.Second,
		needProgressDuringFault: true,
	},
	"connection_pool_exhaustion": {
		maxFirstProgressAfterClear: 30 * time.Second,
	},
	"run_event_flood": {
		needAllCompleted:        true,
		needProgressDuringFault: true,
	},
	"clock_skew": {
		needAllCompleted:        true,
		needProgressDuringFault: true,
	},
	"cascading_failure": {
		allowRepeats:            true,
		maxLastFinishAfterStart: 10 * time.Minute,
	},
	"disk_full": {
		needFullDisk:               true,
		maxFirstProgressAfterClear: 30 * time.Second,
	},
	"advisory_lock_hold": {
		needAllCompleted:           true,
		maxLeaderRecovery:          45 * time.Second,
		maxFirstProgressAfterClear: 30 * time.Second,
		needProgressDuringFault:    true,
	},
}

// evaluateChaos lists every way the result misses the scenario's pass bar.
// An empty list is a pass.
func evaluateChaos(exp chaosExpectation, r ChaosResult) []string {
	var v []string
	add := func(format string, args ...any) { v = append(v, fmt.Sprintf(format, args...)) }

	if r.Error != "" {
		add("chaos action failed: %s", r.Error)
	}
	if r.Accepted == 0 {
		add("no trigger was accepted, so the scenario proved nothing")
	}
	if r.Lost > 0 {
		add("%d of %d accepted runs lost (no row, or not terminal after the settle window): %s",
			r.Lost, r.Accepted, strings.Join(r.LostRunIDs, ", "))
	}
	if exp.needAllCompleted && r.EndedNotCompleted > 0 {
		add("%d of %d accepted runs ended without completing: %v", r.EndedNotCompleted, r.Accepted, r.EndedBy)
	}
	if r.Repeated > 0 && !exp.allowRepeats {
		add("%d runs were delivered to the endpoint more than once", r.Repeated)
	}
	if !r.HealthyAfter {
		add("API not healthy after the fault")
	}
	if r.Accepted > 0 && !r.ProgressAfterClear {
		add("no run completed after the fault cleared")
	}
	if exp.needProgressDuringFault && r.ProgressDuringFault == 0 {
		add("no run completed while the fault was on")
	}
	if exp.maxDowntime > 0 && r.ProgressAfterClear {
		if downtime := r.FaultDuration + r.FirstProgressAfterClear; downtime > exp.maxDowntime {
			add("downtime %s exceeds %s", downtime.Round(time.Millisecond), exp.maxDowntime)
		}
	}
	if exp.maxFirstProgressAfterClear > 0 && r.ProgressAfterClear && r.FirstProgressAfterClear > exp.maxFirstProgressAfterClear {
		add("first completed run %s after the fault cleared exceeds %s", r.FirstProgressAfterClear.Round(time.Millisecond), exp.maxFirstProgressAfterClear)
	}
	if exp.maxLastFinishAfterClear > 0 && r.LastFinishAfterClear > exp.maxLastFinishAfterClear {
		add("last run finished %s after the fault cleared, over %s", r.LastFinishAfterClear.Round(time.Millisecond), exp.maxLastFinishAfterClear)
	}
	if exp.maxLastFinishAfterStart > 0 && r.LastFinishAfterStart > exp.maxLastFinishAfterStart {
		add("last run finished %s after the fault started, over %s", r.LastFinishAfterStart.Round(time.Millisecond), exp.maxLastFinishAfterStart)
	}

	m := r.Measurements
	if exp.maxRealtimeResume > 0 {
		switch {
		case !m.RealtimeResumed:
			add("realtime did not resume after the fault cleared")
		case m.RealtimeResume > exp.maxRealtimeResume:
			add("realtime resumed %s after the fault cleared, over %s", m.RealtimeResume.Round(time.Millisecond), exp.maxRealtimeResume)
		}
	}
	if exp.maxLeaderRecovery > 0 {
		if m.LeaderCyclesWhileHeld > 0 {
			add("reaper ran %d cycles while another session held its leader lock", m.LeaderCyclesWhileHeld)
		}
		switch {
		case !m.LeaderRecovered:
			add("reaper did not run again after the lock holder died")
		case m.LeaderRecovery > exp.maxLeaderRecovery:
			add("reaper ran again %s after the lock holder died, over %s", m.LeaderRecovery.Round(time.Millisecond), exp.maxLeaderRecovery)
		}
	}
	if m.FloodEvents > 0 {
		switch {
		case m.FloodInsertError == "" && m.FloodEventsStored != m.FloodEvents:
			add("flood insert reported success but stored %d of %d events", m.FloodEventsStored, m.FloodEvents)
		case m.FloodInsertError != "" && m.FloodEventsStored != 0:
			add("flood insert failed (%s) but left %d events behind", m.FloodInsertError, m.FloodEventsStored)
		}
	}
	if exp.needFullDisk {
		if m.DiskFullError == "" {
			add("no write was refused for lack of space, so the disk was never full")
		}
		switch {
		case !m.CorruptionChecked:
			add("corruption was not checked after the disk filled")
		case m.CorruptionError != "":
			add("corruption check failed: %s", m.CorruptionError)
		}
		if m.EngineRestarts > 0 {
			add("the engine restarted %d times", m.EngineRestarts)
		}
	}
	if m.SkewRowsInserted > 0 {
		if err := clockSkewVerdict(int(m.SkewRowsSurvived), int(m.SkewRowsInserted)); err != nil {
			add("%s", err.Error())
		}
		if m.SkewRowsDispatched > 0 {
			add("%d future-dated runs were delivered before they were due", m.SkewRowsDispatched)
		}
	}
	return v
}
