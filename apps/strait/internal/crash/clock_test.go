//go:build crash

package crash

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// clockLease is the claim lease (STALE_THRESHOLD) of the clock tests: short
// enough that a pause past it is quick, long enough that a 6 s pause stays
// inside it with the 2 s heartbeat flush interval on top.
var clockLeaseEnv = map[string]string{
	"HEARTBEAT_INTERVAL":      "1s",
	"WORKER_DB_SYNC_INTERVAL": "2s",
	"STALE_THRESHOLD":         "12s",
	"REAPER_INTERVAL":         "1s",
}

const (
	clockPauseInside = 6 * time.Second
	clockPausePast   = 20 * time.Second
	// firstRetryDelay is the engine's default delay before a job run's second
	// attempt: 1 s, plus or minus 20 % jitter.
	firstRetryDelay = time.Second
)

// clockProbe is one subtest's jobs: a job whose calls always succeed, for
// delayed runs and stalls, and an endpoint whose first attempts fail, for the
// retry timer.
type clockProbe struct {
	okJob   string
	okEP    *Endpoint
	retryEP *Endpoint
}

func newClockProbe(ctx context.Context, t *testing.T, s *Stack, name string) clockProbe {
	t.Helper()
	p := clockProbe{
		okEP:    s.NewEndpoint(EndpointConfig{}),
		retryEP: s.NewEndpoint(EndpointConfig{FailAttempts: 1}),
	}
	var err error
	p.okJob, err = s.CreateJobWith(ctx, JobSpec{Name: name + "-ok", TimeoutSecs: 600}, JobOptions{EndpointURL: p.okEP.URL()})
	require.NoError(t, err)
	return p
}

// delayed schedules n delayed runs due over 5 s starting lead from now, waits
// until all are terminal, and returns their wakes.
func (p clockProbe) delayed(ctx context.Context, t *testing.T, s *Stack, prefix string, n int, lead time.Duration) []TimerWake {
	t.Helper()
	first := time.Now().Add(lead)
	window := 5 * time.Second
	_, err := s.ScheduleRuns(ctx, p.okJob, scheduleSpread(prefix, n, first, window))
	require.NoError(t, err)
	require.Less(t, time.Now(), first, "scheduling took longer than the lead time")
	require.NoError(t, waitUntil(ctx, first.Add(window)))
	rep, err := s.WaitFinished(ctx, nil, 2*time.Minute)
	require.NoError(t, err)
	assert.Empty(t, rep.Problems(), rep.String())
	all, err := s.TimerWakes(ctx)
	require.NoError(t, err)
	var out []TimerWake
	for _, w := range all {
		if strings.HasPrefix(w.Key, prefix+"-") {
			out = append(out, w)
		}
	}
	require.Len(t, out, n)
	return out
}

// retryResult is what the retry timer did for a batch of runs whose first
// attempt failed.
type retryResult struct {
	// report is the invariant report once every run was terminal.
	report Report
	ids    []string
	calls  map[string][]Call
	runs   map[string]RunState
	// shifts is, per scheduled retry, how far its due time sits from the
	// database clock: next_retry_at (stamped by the engine process that
	// failed the attempt) minus scheduled_at (the database's NOW() in the
	// same insert) minus the 1 s default delay. Jitter adds up to 200 ms.
	shifts []time.Duration
	// shiftIDs names the run of each entry of shifts.
	shiftIDs []string
	// gaps is, per run, the time from the failed first answer to the second
	// attempt's call, on the test's clock.
	gaps []time.Duration
	// gapIDs names the run of each entry of gaps.
	gapIDs []string
}

// without lists the ids that are not in skip.
func without(ids, skip []string) []string {
	var out []string
	for _, id := range ids {
		if !slices.Contains(skip, id) {
			out = append(out, id)
		}
	}
	return out
}

// excludeClockExpired handles runs that finished expired because an engine
// process clock stamped their expiry or retry due time in the past (bug). Each
// is excluded from the checks of the rest of the stack and, outside strict
// mode, dropped from rep so it is not reported as a failure; in strict mode rep
// keeps them and fails.
func excludeClockExpired(t *testing.T, s *Stack, rep *Report, bug string) {
	t.Helper()
	var ids []string
	for _, r := range rep.NotCompleted {
		if r.Status == domain.StatusExpired {
			ids = append(ids, r.ID)
		}
	}
	if len(ids) == 0 {
		return
	}
	s.Exclude(ids...)
	t.Logf("%d runs expired on a clock miss (%s): %v", len(ids), bug, ids)
	if knownMiss(t, bug) {
		return
	}
	rep.NotCompleted = slices.DeleteFunc(slices.Clone(rep.NotCompleted), func(r RunState) bool { return slices.Contains(ids, r.ID) })
}

// explain logs, for each listed run, its state, its calls, its retry rows,
// and its lifecycle events.
func (r retryResult) explain(ctx context.Context, t *testing.T, s *Stack, lines []string) {
	t.Helper()
	for _, line := range lines {
		id, _, _ := strings.Cut(line, " ")
		calls := make([]string, 0, len(r.calls[id]))
		for _, c := range r.calls[id] {
			calls = append(calls, fmt.Sprintf("attempt=%d status=%d at=%s answered=%s", c.Attempt, c.Status, c.At.Format("15:04:05.000"), c.AnsweredAt.Format("15:04:05.000")))
		}
		rows, err := s.DB.Query(ctx, `
			SELECT rt.attempt, rt.cleared, COALESCE(to_char(rt.next_retry_at, 'HH24:MI:SS.MS'), '-'), to_char(rt.scheduled_at, 'HH24:MI:SS.MS')
			FROM job_retries rt WHERE rt.run_id = $1 ORDER BY rt.id`, id)
		require.NoError(t, err)
		var retries []string
		for rows.Next() {
			var attempt int
			var cleared bool
			var next, at string
			require.NoError(t, rows.Scan(&attempt, &cleared, &next, &at))
			retries = append(retries, fmt.Sprintf("attempt=%d cleared=%t next=%s written=%s", attempt, cleared, next, at))
		}
		rows.Close()
		var events []string
		erows, err := s.DB.Query(ctx, `
			SELECT COALESCE(from_status, '-'), to_status, attempt, to_char(created_at, 'HH24:MI:SS.MS')
			FROM job_run_lifecycle_events WHERE run_id = $1 ORDER BY id`, id)
		require.NoError(t, err)
		for erows.Next() {
			var from, to, at string
			var attempt int
			require.NoError(t, erows.Scan(&from, &to, &attempt, &at))
			events = append(events, fmt.Sprintf("%s>%s#%d@%s", from, to, attempt, at))
		}
		erows.Close()
		t.Logf("run %s ends %s attempt=%d; calls: %s; retries: %s; events: %s", id, r.runs[id].Status, r.runs[id].Attempt,
			strings.Join(calls, ", "), strings.Join(retries, ", "), strings.Join(events, " "))
	}
}

// secondCalls counts a run's calls of attempt 2: its retry firing.
func (r retryResult) secondCalls(id string) int {
	n := 0
	for _, c := range r.calls[id] {
		if c.Attempt == 2 {
			n++
		}
	}
	return n
}

// duplicated lists runs whose retry fired more than once.
func (r retryResult) duplicated() []string {
	var out []string
	for _, id := range r.ids {
		if r.secondCalls(id) > 1 || len(r.calls[id]) > 2 {
			out = append(out, fmt.Sprintf("%s retry_calls=%d all_calls=%d", id, r.secondCalls(id), len(r.calls[id])))
		}
	}
	return out
}

// lostIDs lists the runs whose retry never fired.
func (r retryResult) lostIDs() []string {
	var out []string
	for _, id := range r.ids {
		if r.secondCalls(id) == 0 {
			out = append(out, id)
		}
	}
	return out
}

// lost lists runs whose retry never fired.
func (r retryResult) lost() []string {
	var out []string
	for _, id := range r.ids {
		if r.secondCalls(id) == 0 {
			out = append(out, fmt.Sprintf("%s retry_calls=0 all_calls=%d", id, len(r.calls[id])))
		}
	}
	return out
}

// check asserts that every run's retry fired exactly once and that every run
// completed, and that the due-time and gap percentiles are over one sample per
// retry: a percentile over only the retries that fired would pass while the
// others never ran. A retry already due when it is written can be promoted
// before its requeue commits, and the run then waits for its expiry; lostBug
// names the filed bug when the scenario is known to lose retries that way,
// and "" asserts there are none.
func (r retryResult) check(ctx context.Context, t *testing.T, s *Stack, id, lostBug string) {
	t.Helper()
	assert.Empty(t, r.duplicated(), "retries that fired more than once")
	lost := r.lost()
	rep := r.report
	// skip is the runs whose retry is a tolerated known miss: they have no
	// second call, so no failed-answer-to-retry-call sample, and one that
	// expired before its first attempt has no retry row either.
	var skip []string
	if len(lost) > 0 {
		t.Logf("%s finding: %d of %d retries never fired", id, len(lost), len(r.ids))
		r.explain(ctx, t, s, lost)
		if lostBug != "" {
			// The lost runs are reported once, here; later checks of the stack
			// skip them, in strict mode too, so one miss is not reported again by
			// every subtest after it.
			s.Exclude(r.lostIDs()...)
		}
		if lostBug != "" && !knownMiss(t, lostBug) {
			// Outside strict mode the samples and the report are checked without
			// the lost runs.
			ids := r.lostIDs()
			skip = ids
			rep.NotCompleted = slices.DeleteFunc(slices.Clone(rep.NotCompleted), func(rs RunState) bool { return slices.Contains(ids, rs.ID) })
			lost = nil
		}
	}
	assert.Empty(t, lost, "retries that never fired")
	// Each retry row is written when the attempt fails, whether or not the
	// retry later fires, so every run has a due-time sample; only a run whose
	// retry never fired has no gap sample.
	assert.Empty(t, without(without(r.ids, r.shiftIDs), skip), "runs without a due-time sample")
	assert.Empty(t, without(without(r.ids, r.gapIDs), skip), "runs without a failed-answer-to-retry-call sample")
	assert.Empty(t, rep.Problems(), rep.String())
}

func (r retryResult) String() string {
	var lowest time.Duration
	if len(r.shifts) > 0 {
		lowest = slices.Min(r.shifts)
	}
	return fmt.Sprintf("retries=%d due-time shift min=%s p50=%s max=%s; failed answer to retry call p50=%s max=%s",
		len(r.shifts),
		lowest.Round(time.Millisecond), Percentile(r.shifts, 50).Round(time.Millisecond), Percentile(r.shifts, 100).Round(time.Millisecond),
		Percentile(r.gaps, 50).Round(time.Millisecond), Percentile(r.gaps, 100).Round(time.Millisecond))
}

// retries triggers n runs whose first attempt fails, waits until all are
// terminal, and reads what their retry timers did. Each run has its own job
// and endpoint URL: the dispatcher keeps one circuit breaker per endpoint
// URL, and an endpoint that fails every first attempt would trip it and
// snooze the retries for a minute.
func (p clockProbe) retries(ctx context.Context, t *testing.T, s *Stack, prefix string, n int) retryResult {
	t.Helper()
	var res retryResult
	for i := range n {
		key := fmt.Sprintf("%s-%03d", prefix, i)
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: key}, JobOptions{EndpointURL: p.retryEP.URL() + "/" + key})
		require.NoError(t, err)
		id, err := s.TriggerRun(ctx, jobID, key)
		require.NoError(t, err)
		res.ids = append(res.ids, id)
	}
	rep, err := s.WaitFinished(ctx, nil, 2*time.Minute)
	require.NoError(t, err)
	res.report = rep
	runs, err := s.Runs(ctx)
	require.NoError(t, err)
	res.runs = make(map[string]RunState)
	for _, r := range runs {
		res.runs[r.ID] = r
	}
	res.calls = ByKey(p.retryEP.Calls())
	for _, id := range res.ids {
		var failedAt, retriedAt time.Time
		for _, c := range res.calls[id] {
			if c.Attempt == 1 && failedAt.IsZero() {
				failedAt = c.AnsweredAt
			}
			if c.Attempt == 2 && retriedAt.IsZero() {
				retriedAt = c.At
			}
		}
		if !failedAt.IsZero() && !retriedAt.IsZero() {
			res.gaps = append(res.gaps, retriedAt.Sub(failedAt))
			res.gapIDs = append(res.gapIDs, id)
		}
	}
	rows, err := s.DB.Query(ctx, `
		SELECT rt.run_id, EXTRACT(EPOCH FROM (rt.next_retry_at - rt.scheduled_at))::float8
		FROM job_retries rt
		WHERE rt.run_id = ANY($1) AND NOT rt.cleared AND rt.attempt = 2`, res.ids)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var runID string
		var secs float64
		require.NoError(t, rows.Scan(&runID, &secs))
		res.shiftIDs = append(res.shiftIDs, runID)
		res.shifts = append(res.shifts, time.Duration(secs*float64(time.Second))-firstRetryDelay)
	}
	require.NoError(t, rows.Err())
	return res
}

// clockStack starts api, worker-1, and worker-2 from the clock binary, each
// with its own clock at zero offset.
func clockStack(ctx context.Context, t *testing.T) (*Stack, map[string]*Clock) {
	t.Helper()
	bin := ClockBinary(t)
	s := Start(t, Config{Env: clockLeaseEnv})
	clocks := make(map[string]*Clock)
	for _, p := range s.Processes() {
		c := NewClock(t)
		clocks[p.Name()] = c
		p.UseClock(bin, c)
		require.NoError(t, p.Restart(ctx))
	}
	return s, clocks
}

// setClocks sets each named clock, waits until its process confirms it applied
// the offset, and returns a func that puts every clock back to zero and waits
// the same way.
func setClocks(t *testing.T, clocks map[string]*Clock, offsets map[string]time.Duration) func() {
	t.Helper()
	apply := func(c *Clock, d time.Duration) {
		t.Helper()
		require.NoError(t, c.Set(d))
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		require.NoError(t, c.WaitApplied(ctx))
	}
	for name, d := range offsets {
		apply(clocks[name], d)
	}
	return func() {
		for _, c := range clocks {
			apply(c, 0)
		}
	}
}

// absDuration returns |d|.
func absDuration(d time.Duration) time.Duration {
	if d < 0 {
		return -d
	}
	return d
}

// TestEngineProcessClocks gives the engine processes skewed and jumping wall
// clocks while Postgres keeps the real one, and checks timers, retries, and
// the claim lease. Each process runs the clock binary (ClockBinary), whose
// time.Now adds an offset the test sets live; monotonic time stays real, as
// it does when an operating system steps its clock.
//
// Which clock decides what, in the engine: a delayed run comes due when
// the database's NOW() passes its scheduled_at, and a claim's lease expires
// when the database's NOW() passes its last heartbeat (also stamped with
// NOW()) by STALE_THRESHOLD. A retry's due time is stamped by the engine
// process that failed the attempt, from its own clock, and compared with the
// database's NOW(); a run's expiry is stamped by the API process the same way.
// DUR-Q1 decides the database clock for all of them.
func TestEngineProcessClocks(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Minute)
	defer cancel()
	s, clocks := clockStack(ctx, t)
	w1, w2 := s.Process("worker-1"), s.Process("worker-2")

	t.Run("DUR-092 clocks a few seconds off keep the lease, the stall window, and one fire per timer", func(t *testing.T) {
		reset := setClocks(t, clocks, map[string]time.Duration{"worker-1": 5 * time.Second, "worker-2": -5 * time.Second})
		defer reset()
		p := newClockProbe(ctx, t, s, "skew5")

		wakes := p.delayed(ctx, t, s, "skew5", 300, 10*time.Second)
		late, unwoken := lateness(wakes)
		t.Logf("delayed: late p50=%s p99=%s max=%s", Percentile(late, 50).Round(time.Millisecond), Percentile(late, 99).Round(time.Millisecond), Percentile(late, 100).Round(time.Millisecond))
		assert.Empty(t, unwoken, "timers that never woke")
		assert.Empty(t, firedMoreThanOnce(wakes), "timers promoted more than once")
		assert.Less(t, samplePercentile(t, late, len(wakes), 99, "delayed wake"), timerWakeBound, "delayed wake p99")

		rr := p.retries(ctx, t, s, "skew5-retry", 20)
		t.Logf("retry timer: %s", rr)
		rr.check(ctx, t, s, "DUR-092", "strait-v2-plan#29")

		inside := stall(ctx, t, s, p.okEP, p.okJob, "skew5-inside", 5, w1, w2, clockPauseInside, 3*time.Second, false)
		assert.Empty(t, inside.takenOverBeforeResume(), "runs of a +5 s process taken over inside the lease")
		for _, id := range inside.ids {
			assert.Len(t, inside.calls[id], 1, "calls for run %s inside the lease", id)
			assert.Equal(t, domain.StatusCompleted, inside.runs[id].Status, "run %s", id)
		}
		assert.Empty(t, inside.report.Problems(), inside.report.String())
		past := stall(ctx, t, s, p.okEP, p.okJob, "skew5-past", 5, w2, w1, clockPausePast, 3*time.Second, false)
		assert.Len(t, past.takenOverBeforeResume(), 5, "runs of a -5 s process taken over past the lease")
		for _, id := range past.ids {
			assert.LessOrEqual(t, len(past.calls[id]), 2, "calls for run %s past the lease", id)
			assert.True(t, past.runs[id].Status.IsTerminal(), "run %s ends %s", id, past.runs[id].Status)
		}
		// A process paused past its lease answers the call it made and the next
		// owner calls again, so the endpoint legitimately has two effects for each
		// of these runs: the report's repeated effects are not a finding here.
		assert.Empty(t, past.report.NotFinished, "runs that never finished")
		s.Exclude(past.ids...)
	})

	t.Run("DUR-093 a backward clock jump of one hour stalls no timer and fires none twice", func(t *testing.T) {
		p := newClockProbe(ctx, t, s, "jump")
		first := time.Now().Add(20 * time.Second)
		_, err := s.ScheduleRuns(ctx, p.okJob, scheduleSpread("jump", 300, first, 10*time.Second))
		require.NoError(t, err)
		require.NoError(t, waitUntil(ctx, first.Add(-8*time.Second)))
		reset := setClocks(t, clocks, map[string]time.Duration{"worker-1": -time.Hour, "worker-2": -time.Hour})
		defer reset()
		rr := p.retries(ctx, t, s, "jump-retry", 20)
		// Checked first: it reports the retries the jump lost and excludes them
		// from the checks after it.
		rr.check(ctx, t, s, "DUR-093", "strait-v2-plan#29")
		require.NoError(t, waitUntil(ctx, first.Add(10*time.Second)))
		finished, err := s.WaitFinished(ctx, nil, 2*time.Minute)
		require.NoError(t, err)
		assert.Empty(t, finished.Problems(), finished.String())
		all, err := s.TimerWakes(ctx)
		require.NoError(t, err)
		var wakes []TimerWake
		for _, w := range all {
			if strings.HasPrefix(w.Key, "jump-") {
				wakes = append(wakes, w)
			}
		}
		late, unwoken := lateness(wakes)
		t.Logf("delayed after the jump: late p50=%s p99=%s max=%s", Percentile(late, 50).Round(time.Millisecond), Percentile(late, 99).Round(time.Millisecond), Percentile(late, 100).Round(time.Millisecond))
		t.Logf("retry timer after the jump: %s", rr)
		if Percentile(rr.gaps, 50) < firstRetryDelay*8/10 {
			t.Logf("DUR-093 finding: after a -1 h jump a retry fires as soon as it is scheduled (failed answer to retry call p50=%s) instead of after its 1 s delay: the due time comes from the process clock", Percentile(rr.gaps, 50).Round(time.Millisecond))
		}

		require.Len(t, wakes, 300)
		assert.Empty(t, unwoken, "timers that never woke")
		assert.Empty(t, firedMoreThanOnce(wakes), "timers promoted more than once")
		assert.Less(t, samplePercentile(t, late, len(wakes), 100, "delayed wake after the jump"), timerWakeBound, "latest delayed wake after the jump")
		assert.Less(t, Percentile(rr.gaps, 100), 5*time.Second, "slowest retry after the jump")
	})

	t.Run("DUR-094 two engine processes with clocks 10 s apart fire each timer once", func(t *testing.T) {
		reset := setClocks(t, clocks, map[string]time.Duration{"worker-1": 10 * time.Second})
		defer reset()
		p := newClockProbe(ctx, t, s, "apart")
		wakes := p.delayed(ctx, t, s, "apart", 500, 10*time.Second)
		late, unwoken := lateness(wakes)
		rr := p.retries(ctx, t, s, "apart-retry", 40)
		var fast, slow int
		for _, sh := range rr.shifts {
			if sh > 5*time.Second {
				slow++
			} else {
				fast++
			}
		}
		t.Logf("delayed: late p50=%s p99=%s max=%s (due time decided by the database clock)",
			Percentile(late, 50).Round(time.Millisecond), Percentile(late, 99).Round(time.Millisecond), Percentile(late, 100).Round(time.Millisecond))
		t.Logf("retry timer: %s; %d retries due on the +10 s clock, %d on the real clock (due time decided by the clock of the process that failed the attempt)", rr, slow, fast)

		assert.Empty(t, unwoken, "timers that never woke")
		assert.Empty(t, firedMoreThanOnce(wakes), "timers promoted more than once")
		assert.Less(t, samplePercentile(t, late, len(wakes), 99, "delayed wake"), timerWakeBound, "delayed wake p99")
		rr.check(ctx, t, s, "DUR-094", "")
	})

	t.Run("DUR-095 expiry and due decisions use the database clock, not the engine process clock", func(t *testing.T) {
		reset := setClocks(t, clocks, map[string]time.Duration{"worker-1": -time.Hour, "worker-2": -time.Hour})
		defer reset()
		p := newClockProbe(ctx, t, s, "dbclock")

		wakes := p.delayed(ctx, t, s, "dbclock", 100, 10*time.Second)
		late, unwoken := lateness(wakes)
		assert.Empty(t, unwoken, "timers that never woke")
		assert.Less(t, samplePercentile(t, late, len(wakes), 100, "delayed wake"), timerWakeBound, "delayed wake on engine clocks 1 h behind the database")

		// Runs a clock miss ends expired are excluded from every check after the
		// one that reports them.
		const clockBug = "strait-v2-plan#29"
		inside := stall(ctx, t, s, p.okEP, p.okJob, "dbclock-inside", 5, w1, w2, clockPauseInside, 3*time.Second, false)
		assert.Empty(t, inside.takenOverBeforeResume(), "runs taken over inside the lease on engine clocks 1 h behind the database")
		excludeClockExpired(t, s, &inside.report, clockBug)
		assert.Empty(t, inside.report.Problems(), inside.report.String())

		rr := p.retries(ctx, t, s, "dbclock-retry", 10)
		excludeClockExpired(t, s, &rr.report, clockBug)
		t.Logf("retry timer: %s", rr)
		rr.check(ctx, t, s, "DUR-095", clockBug)
		require.NotEmpty(t, rr.shifts)
		checkBar(t, "DUR-095", absDuration(Percentile(rr.shifts, 50)), timerWakeBound, "retry due time shift from the database clock with engine clocks at -1 h")

		// The API clock is moved only now: it stamps every run's expiry, and a
		// run created with an expiry in the past can end expired before it is
		// dispatched (#28), which would lose the stall and retry runs above to
		// the expiry miss instead of measuring the worker clocks.
		setClocks(t, clocks, map[string]time.Duration{"api": -time.Hour})
		var expiryShift float64
		var out struct {
			ID string `json:"id"`
		}
		status, err := s.post(ctx, "/v1/jobs/"+p.okJob+"/trigger", "dbclock-expiry", map[string]any{"payload": map[string]any{"key": "dbclock-expiry"}, "ttl_secs": 600}, &out)
		require.NoError(t, err)
		require.Contains(t, []int{200, 201}, status)
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT EXTRACT(EPOCH FROM (expires_at - NOW() - interval '600 seconds'))::float8
			FROM job_run_state WHERE run_id = $1`, out.ID).Scan(&expiryShift))
		shift := time.Duration(expiryShift * float64(time.Second))
		t.Logf("run expiry stamped by an API process at -1 h: expires_at sits %s from the database clock", shift.Round(time.Millisecond))
		checkBar(t, "DUR-095", absDuration(shift), timerWakeBound, "run expiry shift from the database clock with the API clock at -1 h")
		finished, err := s.WaitFinished(ctx, nil, 2*time.Minute)
		require.NoError(t, err)
		excludeClockExpired(t, s, &finished, "strait-v2-plan#28")
		assert.Empty(t, finished.Problems(), finished.String())
	})
}
