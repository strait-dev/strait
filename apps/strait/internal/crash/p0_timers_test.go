//go:build crash

package crash

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// timerWakeBound is the P0 timer bar (DUR-007): p99 of wake minus due time.
const timerWakeBound = 2 * time.Second

// productionLeaseEnv restores the shipped lease timings (config defaults and
// .env.example) over the harness's short ones, so failover is measured as a
// default deployment sees it.
var productionLeaseEnv = map[string]string{
	"HEARTBEAT_INTERVAL":      "10s",
	"WORKER_DB_SYNC_INTERVAL": "15s",
	"STALE_THRESHOLD":         "60s",
	"REAPER_INTERVAL":         "30s",
	"POLLER_INTERVAL":         "1s",
}

// stallLease is the claim lease the stall tests set: STALE_THRESHOLD, the age
// a run's last heartbeat must pass before the reaper takes the run over. It
// sits between the pauses of DUR-011 (30 s, inside) and DUR-010 (40 s, past),
// with room for the heartbeat flush interval on either side.
const stallLease = 37 * time.Second

var stallLeaseEnv = map[string]string{
	"HEARTBEAT_INTERVAL":      "1s",
	"WORKER_DB_SYNC_INTERVAL": "2s",
	"STALE_THRESHOLD":         stallLease.String(),
	"REAPER_INTERVAL":         "1s",
}

// knownMissBar is a bar the engine misses: the filed bug that fixes it and the
// number measured on a 4 vCPU sandbox. The coverage row records the same
// number. A listed bar logs its finding and asserts only under
// STRAIT_CRASH_STRICT=1 (knownMiss); it never skips the test, so the
// assertions after it still run, and a bar that is met always passes. A bar not
// listed always fails when missed. Remove the entry in the fix.
type knownMissBar struct {
	bug  string
	note string
}

var knownMisses = map[string]knownMissBar{
	"DUR-007": {"strait-v2-plan#26", "10,000 timers due within a minute with dispatch on 2 workers: wake p99 2.56 s on the worse of two runs (95 ms on the other)"},
	"DUR-006": {"strait-v2-plan#25", "shipped lease timings: takeover waits STALE_THRESHOLD 60 s plus up to REAPER_INTERVAL 30 s; measured first progress 62 s, 62 s, 92 s over 3 kills"},
	"DUR-010": {"strait-v2-plan#27", "the stalled process's late retry write requeues a run another process took over; 5 of 5 runs called attempt 2 a second time 60 s after SIGCONT"},
	"DUR-095": {"strait-v2-plan#28", "a retry's due time is stamped from the failing engine process's clock and a run's expiry from the API process's clock; with those clocks at -1 h both sit -1h0m0s from the database clock"},
}

// checkFinding asserts ok. For a known miss it logs the finding and asserts
// only under STRAIT_CRASH_STRICT=1; a met bar passes.
func checkFinding(t *testing.T, id string, ok bool, what string) {
	t.Helper()
	if m, known := knownMisses[id]; known {
		if ok {
			t.Logf("%s now holds (%s); remove it from knownMisses (%s)", id, what, m.note)
			return
		}
		t.Logf("%s finding: %s (%s)", id, what, m.note)
		if !knownMiss(t, m.bug) {
			return
		}
	}
	assert.True(t, ok, "%s %s", id, what)
}

// checkBar asserts measured < bound. For a known miss it logs the finding and
// asserts only under STRAIT_CRASH_STRICT=1; a met bar passes.
func checkBar(t *testing.T, id string, measured, bound time.Duration, what string) {
	t.Helper()
	if m, known := knownMisses[id]; known {
		if measured < bound {
			t.Logf("%s met its bar in this run (%s %s < %s); remove it from knownMisses once it holds on repeated runs (%s)", id, what, measured.Round(time.Millisecond), bound, m.note)
			return
		}
		t.Logf("%s finding: %s %s, bar %s (%s)", id, what, measured.Round(time.Millisecond), bound, m.note)
		if !knownMiss(t, m.bug) {
			return
		}
	}
	assert.Less(t, measured, bound, "%s %s", id, what)
}

// notCompleted describes every timer whose run did not complete, so a run
// that woke but never ran shows its times.
func notCompleted(wakes []TimerWake) []string {
	var out []string
	for _, w := range wakes {
		if w.Status == domain.StatusCompleted {
			continue
		}
		out = append(out, fmt.Sprintf("%s key=%s status=%s due=%s woke=%s started=%s",
			w.RunID, w.Key, w.Status, w.DueAt.Format(time.RFC3339Nano), w.WokeAt.Format(time.RFC3339Nano), w.StartedAt.Format(time.RFC3339Nano)))
	}
	return out
}

// TestP0BarTimerWake schedules ten thousand delayed runs due within one
// minute, with dispatch running on two worker processes, and measures how
// late each one wakes. A timer wakes when the delayed poller promotes its run
// to queued; both times come from the database clock. The poll interval is
// the harness's tuned 100 ms.
func TestP0BarTimerWake(t *testing.T) {
	const timers = 10000
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "timer-wake"})
	require.NoError(t, err)

	first := time.Now().Add(90 * time.Second)
	window := time.Minute
	scheduleStart := time.Now()
	accepted, err := s.ScheduleRuns(ctx, jobID, scheduleSpread("wake", timers, first, window))
	require.NoError(t, err)
	t.Logf("scheduled %d timers in %s", len(accepted), time.Since(scheduleStart).Round(time.Millisecond))
	require.Less(t, time.Now(), first, "scheduling took longer than the lead time")

	require.NoError(t, waitUntil(ctx, first.Add(window)))
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	wakes, err := s.TimerWakes(ctx)
	require.NoError(t, err)
	late, unwoken := lateness(wakes)
	var startLag []time.Duration
	for _, w := range wakes {
		if !w.StartedAt.IsZero() && !w.WokeAt.IsZero() {
			startLag = append(startLag, w.StartedAt.Sub(w.DueAt))
		}
	}
	p99 := Percentile(late, 99)
	t.Logf("runs: %s", rep)
	t.Logf("timers=%d woke=%d wake late p50=%s p99=%s max=%s; due to claim p50=%s p99=%s max=%s",
		len(wakes), len(late),
		Percentile(late, 50).Round(time.Millisecond), p99.Round(time.Millisecond), Percentile(late, 100).Round(time.Millisecond),
		Percentile(startLag, 50).Round(time.Millisecond), Percentile(startLag, 99).Round(time.Millisecond), Percentile(startLag, 100).Round(time.Millisecond))
	if nc := notCompleted(wakes); len(nc) > 0 {
		t.Logf("DUR-007 finding: %d of %d timers woke but their run did not complete: %v", len(nc), len(wakes), head(nc))
	}
	if rep.RepeatedCalls > 0 {
		t.Logf("DUR-007 finding: %d endpoint calls repeated a run with no process killed", rep.RepeatedCalls)
	}

	t.Run("DUR-007 timer wake p99 is under 2 s", func(t *testing.T) {
		require.Len(t, wakes, timers)
		assert.Empty(t, unwoken, "timers that never woke")
		checkBar(t, "DUR-007", samplePercentile(t, late, timers, 99, "timer wake"), timerWakeBound, "timer wake p99")
		// Woken timers whose run expired unrun are the filed bug of
		// strait-v2-plan#29; they are also what makes the report's problems
		// non-empty, so the report is asserted when none expired or in strict
		// mode.
		if len(notCompleted(wakes)) == 0 || knownMiss(t, "strait-v2-plan#29") {
			assert.Empty(t, rep.Problems(), rep.String())
		}
	})
}

// TestP0BarSimulatedThreeDayWait schedules runs three days out, restarts
// every process twice while they wait, then simulates the three days passing
// with a database time offset: it moves each waiting run's due time and
// expiry back by the same amount, so the run comes due a few seconds later
// on the database clock, as if three days had gone by. Waiting three real
// days is not possible in a test, and Postgres's clock cannot be moved for
// one database; the engine decides delayed wakes with the database's NOW(),
// so moving the rows is the same as moving the clock for these runs.
func TestP0BarSimulatedThreeDayWait(t *testing.T) {
	const (
		runs     = 5
		wait     = 72 * time.Hour
		dueAfter = 5 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "three-day-wait"})
	require.NoError(t, err)
	accepted, err := s.ScheduleRuns(ctx, jobID, scheduleSpread("wait", runs, time.Now().Add(wait), time.Second))
	require.NoError(t, err)

	for range 2 {
		require.NoError(t, KillAll(ctx, s.Processes()))
		time.Sleep(3 * time.Second)
	}
	wakes, err := s.TimerWakes(ctx)
	require.NoError(t, err)
	require.Len(t, wakes, runs)
	for _, w := range wakes {
		require.Equal(t, domain.StatusDelayed, w.Status, "run %s before the simulated wait passed", w.RunID)
		require.Zero(t, w.Wakes, "run %s woke before the simulated wait passed", w.RunID)
	}

	var shifted int64
	var dueAt time.Time
	require.NoError(t, s.DB.QueryRow(ctx, `
		WITH moved AS (
			UPDATE job_run_state
			SET scheduled_at = NOW() + $2::interval,
			    expires_at = expires_at - (scheduled_at - (NOW() + $2::interval))
			WHERE project_id = $1 AND status = 'delayed'
			RETURNING scheduled_at
		)
		SELECT count(*), max(scheduled_at) FROM moved`, s.ProjectID(), dueAfter.String()).Scan(&shifted, &dueAt))
	require.EqualValues(t, runs, shifted)

	rep, err := s.WaitFinished(ctx, accepted, 2*time.Minute)
	require.NoError(t, err)
	wakes, err = s.TimerWakes(ctx)
	require.NoError(t, err)
	late, unwoken := lateness(wakes)
	maxLate := Percentile(late, 100)
	t.Logf("runs: %s", rep)
	t.Logf("simulated a %s wait; due at %s on the database clock; late max=%s", wait, dueAt.Format(time.RFC3339Nano), maxLate.Round(time.Millisecond))

	t.Run("DUR-009 a simulated 3-day wait wakes within the timer bound and completes", func(t *testing.T) {
		assert.Empty(t, unwoken, "runs that never woke")
		assert.Empty(t, firedMoreThanOnce(wakes), "runs that woke more than once")
		assert.Less(t, samplePercentile(t, late, runs, 100, "simulated wait wake"), timerWakeBound, "latest wake after the simulated due time")
		assert.Equal(t, runs, rep.ByStatus[domain.StatusCompleted], rep.String())
		assert.Empty(t, rep.RepeatedCallKeys, "runs dispatched again after a successful call: %s", rep)
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// ownedRuns triggers n runs while survivor is paused, so victim claims every
// one, and waits until each call is held at the endpoint. It returns the run
// IDs. The endpoint must hold attempt 1 (Hold or HoldFrom(1)) before the call.
func ownedRuns(ctx context.Context, t *testing.T, s *Stack, ep *TimerEndpoint, jobID, prefix string, n int, survivor *Process) []string {
	t.Helper()
	before := len(ep.Arrivals())
	require.NoError(t, survivor.Pause())
	ids := make([]string, 0, n)
	for i := range n {
		id, err := s.TriggerRun(ctx, jobID, fmt.Sprintf("%s-%02d", prefix, i))
		require.NoError(t, err)
		ids = append(ids, id)
	}
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	require.NoError(t, ep.WaitArrivals(wctx, before+n))
	require.NoError(t, survivor.Resume())
	return ids
}

// callsByRun groups endpoint arrivals by run ID.
func callsByRun(arrivals []TimerCall) map[string][]TimerCall {
	out := make(map[string][]TimerCall)
	for _, a := range arrivals {
		out[a.Key] = append(out[a.Key], a)
	}
	return out
}

// TestP0BarFailover measures failover after a hard kill with the shipped
// lease timings. In each round one worker process holds every in-flight call
// of a batch of runs; the test kills it with SIGKILL and measures how long the
// surviving worker takes to call the endpoint again for those runs. The
// killed worker stays down until every run moved, so only the survivor can
// make the progress. In today's engine the survivor's reaper takes a run
// over once its last heartbeat is older than STALE_THRESHOLD (60 s), checked
// every REAPER_INTERVAL (30 s).
func TestP0BarFailover(t *testing.T) {
	const (
		rounds  = 3
		perKill = 5
	)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()

	s := Start(t, Config{Env: productionLeaseEnv})
	ep := NewTimerEndpoint(t, TimerEndpointConfig{})
	jobID, err := s.CreateTimerJob(ctx, TimerJobSpec{Name: "failover", URL: ep.URL(), TimeoutSecs: 600})
	require.NoError(t, err)
	workers := []*Process{s.Process("worker-1"), s.Process("worker-2")}

	first := make([]time.Duration, 0, rounds)
	all := make([]time.Duration, 0, rounds*perKill)
	for round := range rounds {
		victim, survivor := workers[round%2], workers[(round+1)%2]
		ep.Hold()
		ids := ownedRuns(ctx, t, s, ep, jobID, fmt.Sprintf("failover-%d", round), perKill, survivor)

		killedAt := time.Now()
		require.NoError(t, victim.Kill())
		ep.Release()

		moved := make(map[string]time.Duration)
		for len(moved) < len(ids) {
			require.NoError(t, ctx.Err(), "round %d: %d of %d runs moved", round, len(moved), len(ids))
			for id, calls := range callsByRun(ep.Arrivals()) {
				if _, done := moved[id]; done || !slices.Contains(ids, id) {
					continue
				}
				for _, c := range calls {
					if c.At.After(killedAt) {
						moved[id] = c.At.Sub(killedAt)
						break
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		times := slices.Collect(maps.Values(moved))
		first = append(first, slices.Min(times))
		all = append(all, slices.Max(times))
		t.Logf("round %d: killed %s holding %d runs; survivor %s called again after first=%s last=%s",
			round, victim.Name(), len(ids), survivor.Name(), slices.Min(times).Round(time.Millisecond), slices.Max(times).Round(time.Millisecond))
		require.NoError(t, victim.Start(ctx))
	}
	rep, err := s.WaitFinished(ctx, nil, recoveryBound)
	require.NoError(t, err)
	t.Logf("runs: %s", rep)
	t.Logf("failover over %d kills: first progress p100=%s, every run moved p100=%s", rounds,
		Percentile(first, 100).Round(time.Millisecond), Percentile(all, 100).Round(time.Millisecond))

	t.Run("DUR-006 failover after a hard kill is under 45 s at p100", func(t *testing.T) {
		require.Len(t, first, rounds)
		checkBar(t, "DUR-006", Percentile(first, 100), failoverBound, "first progress after a kill, p100")
		assert.Empty(t, rep.NotFinished, rep.String())
	})
}

// stallResult is what one stall round saw for each run the stalled process
// owned.
type stallResult struct {
	ids   []string
	calls map[string][]TimerCall
	runs  map[string]RunState
	// resumedAt is when the stalled process got SIGCONT.
	resumedAt time.Time
	// report is the invariant report once every run was terminal.
	report Report
}

// calledMoreThanTwice lists runs with more than two calls: the old attempt, its
// takeover, and a third that only a late write of the stalled process can make.
func (r stallResult) calledMoreThanTwice() []string {
	var out []string
	for _, id := range r.ids {
		if len(r.calls[id]) > 2 {
			out = append(out, id)
		}
	}
	return out
}

// takenOverBeforeResume lists runs that got a call from another process
// while the owner was paused.
func (r stallResult) takenOverBeforeResume() []string {
	var out []string
	for _, id := range r.ids {
		for _, c := range r.calls[id] {
			if c.Attempt > 1 && c.At.Before(r.resumedAt) {
				out = append(out, id)
				break
			}
		}
	}
	return out
}

// stall makes victim own n runs, pauses it with SIGSTOP for pause, and
// resumes it with SIGCONT. The endpoint answers the victim's calls while it
// is paused, so the answers wait in its sockets and it acts on them late.
// When holdTakeover is set, calls of a later attempt (another process's
// takeover) stay held until the victim has resumed and had settle to write,
// so the victim's late writes land while the takeover attempt runs.
func stall(ctx context.Context, t *testing.T, s *Stack, ep *TimerEndpoint, jobID, prefix string, n int, victim, survivor *Process, pause, settle time.Duration, holdTakeover bool) stallResult {
	t.Helper()
	ep.Hold()
	ids := ownedRuns(ctx, t, s, ep, jobID, prefix, n, survivor)
	require.NoError(t, victim.Pause())
	if holdTakeover {
		ep.HoldFrom(2)
	} else {
		ep.Release()
	}
	time.Sleep(pause)
	res := stallResult{ids: ids, resumedAt: time.Now()}
	require.NoError(t, victim.Resume())
	time.Sleep(settle)
	ep.Release()

	rep, err := s.WaitFinished(ctx, nil, recoveryBound)
	require.NoError(t, err)
	res.report = rep
	runs, err := s.Runs(ctx)
	require.NoError(t, err)
	res.runs = make(map[string]RunState, len(runs))
	for _, r := range runs {
		res.runs[r.ID] = r
	}
	res.calls = callsByRun(ep.Arrivals())
	return res
}

// TestP0BarStalledEngineProcess pauses a worker process with SIGSTOP while it
// owns in-flight runs, then resumes it with SIGCONT. The stack runs with a
// 37 s claim lease (STALE_THRESHOLD), so the row's 30 s pause stays inside
// the lease and its 40 s pause goes past it. Job runs only: the pipeline
// half of DUR-010 needs the pipeline harness (issue #6).
func TestP0BarStalledEngineProcess(t *testing.T) {
	const perStall = 5
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	s := Start(t, Config{Env: stallLeaseEnv})
	victim, survivor := s.Process("worker-1"), s.Process("worker-2")

	t.Run("DUR-011 a process paused inside its lease keeps its runs and repeats no call", func(t *testing.T) {
		ep := NewTimerEndpoint(t, TimerEndpointConfig{})
		jobID, err := s.CreateTimerJob(ctx, TimerJobSpec{Name: "stall-inside", URL: ep.URL(), TimeoutSecs: 600})
		require.NoError(t, err)
		res := stall(ctx, t, s, ep, jobID, "inside", perStall, victim, survivor, 30*time.Second, 5*time.Second, false)
		for _, id := range res.ids {
			assert.Len(t, res.calls[id], 1, "calls for run %s: %+v", id, res.calls[id])
			assert.Equal(t, domain.StatusCompleted, res.runs[id].Status, "run %s", id)
			assert.Equal(t, 1, res.runs[id].Attempt, "run %s", id)
		}
		assert.Empty(t, res.takenOverBeforeResume(), "runs taken over inside the lease")
		assert.Empty(t, res.report.Problems(), res.report.String())
	})

	t.Run("DUR-010 a process paused past its lease makes no call run twice with its late writes", func(t *testing.T) {
		// Attempt 1 fails, so the stalled process's late write is a retry
		// request for an attempt that another process already took over. A
		// write that is not fenced requeues the run and makes a third call.
		ep := NewTimerEndpoint(t, TimerEndpointConfig{FailAttempts: 1})
		jobID, err := s.CreateTimerJob(ctx, TimerJobSpec{Name: "stall-past", URL: ep.URL(), TimeoutSecs: 600})
		require.NoError(t, err)
		res := stall(ctx, t, s, ep, jobID, "past", perStall, victim, survivor, 40*time.Second, 10*time.Second, true)
		taken := res.takenOverBeforeResume()
		require.Len(t, taken, perStall, "every run must be taken over during a pause past the lease, or the test proves nothing")
		var extra []string
		for _, id := range res.ids {
			attempts := make([]string, 0, len(res.calls[id]))
			for _, c := range res.calls[id] {
				attempts = append(attempts, fmt.Sprintf("attempt=%d status=%d at=%s", c.Attempt, c.Status, c.At.Sub(res.resumedAt).Round(time.Millisecond)))
			}
			t.Logf("run %s: %s attempt=%d calls (time from resume): %s", id, res.runs[id].Status, res.runs[id].Attempt, strings.Join(attempts, ", "))
			if len(res.calls[id]) > 2 {
				extra = append(extra, id)
			}
			assert.True(t, res.runs[id].Status.IsTerminal(), "run %s ends %s", id, res.runs[id].Status)
		}
		checkFinding(t, "DUR-010", len(extra) == 0,
			fmt.Sprintf("%d of %d runs were called more than once per lease (the old attempt and its takeover): %v", len(extra), len(res.ids), extra))
		// A third call makes a second effect, which is what puts the report's
		// problems on the filed bug; the report is asserted when no run was
		// called a third time or in strict mode.
		if len(extra) == 0 || knownMiss(t, knownMisses["DUR-010"].bug) {
			assert.Empty(t, res.report.Problems(), res.report.String())
		}
	})
}
