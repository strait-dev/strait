//go:build crash

package crash

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"strait/internal/crashpoint"
	"strait/internal/domain"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// readyRunReconcileBound covers the ready-run reconciler's fixed 5 minute
// interval, counted from the worker start, plus the claim and the call.
const readyRunReconcileBound = 7 * time.Minute

// jobKillProcesses is one API process and two worker processes, so one worker
// can die or stall while the other survives.
func jobKillProcesses(workerEnv map[string]string) []ProcessSpec {
	return []ProcessSpec{
		{Name: "api", Mode: ModeAPI},
		{Name: "worker-1", Mode: ModeWorker, Env: workerEnv},
		{Name: "worker-2", Mode: ModeWorker},
	}
}

// waitExit waits until the current incarnation of p exits.
func waitExit(ctx context.Context, p *Process) error {
	select {
	case <-p.Exited():
		return nil
	case <-ctx.Done():
		return fmt.Errorf("process %s did not exit: %w", p.Name(), ctx.Err())
	}
}

func isTerminal(s domain.RunStatus) bool { return s.IsTerminal() }

// runSnapshot is the saved history of one run: its state, attempt, finish
// time, and how many run events it has.
type runSnapshot struct {
	Status     string
	Attempt    int
	FinishedAt string
	Events     int
}

func readRunSnapshot(ctx context.Context, s *Stack, runID string) (runSnapshot, error) {
	var snap runSnapshot
	err := s.DB.QueryRow(ctx, `
		SELECT rs.status, rs.attempt, COALESCE(rs.finished_at::text, ''),
		       (SELECT count(*) FROM run_events e WHERE e.run_id = rs.run_id)
		FROM job_run_read_state rs
		WHERE rs.run_id = $1`, runID).Scan(&snap.Status, &snap.Attempt, &snap.FinishedAt, &snap.Events)
	if err != nil {
		return snap, fmt.Errorf("read run %s: %w", runID, err)
	}
	return snap, nil
}

func keysOf(arrivals []Call) []string {
	out := make([]string, 0, len(arrivals))
	for _, a := range arrivals {
		out = append(out, a.Key)
	}
	return out
}

// TestJobKillMidCall kills the worker while its call to the endpoint is in
// flight. The second worker is paused until the kill, so the killed worker is
// the only one that can own the call.
func TestJobKillMidCall(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	gate := s.NewGate()
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "mid-call"}, JobOptions{EndpointURL: gate.URL()})
	require.NoError(t, err)
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")

	require.NoError(t, survivor.Pause())
	gate.Hold()
	runID, err := s.TriggerRun(ctx, jobID, "mid-call-1")
	require.NoError(t, err)
	_, err = gate.WaitCalls(ctx, 1)
	require.NoError(t, err)

	require.NoError(t, owner.Kill())
	killedAt := time.Now()
	actx, acancel := context.WithTimeout(ctx, 10*time.Second)
	require.NoError(t, gate.WaitAbandoned(actx, 0), "the gate did not see the killed worker's call drop")
	acancel()
	require.NoError(t, survivor.Resume())
	gate.Release()

	_, err = s.WaitRunStatus(ctx, runID, isTerminal)
	require.NoError(t, err)
	rep, err := s.WaitFinished(ctx, map[string]string{"mid-call-1": runID}, recoveryBound)
	require.NoError(t, err)
	arrivals := gate.Calls()
	t.Logf("runs: %s; calls: %+v; finished %s after the kill", rep, arrivals, time.Since(killedAt).Round(time.Millisecond))

	t.Run("DUR-017 a job call killed mid-call is made again with the same key and has one effect", func(t *testing.T) {
		require.GreaterOrEqual(t, len(arrivals), 2, "the next owner did not make the call again")
		assert.True(t, arrivals[0].Abandoned, "the first call was not in flight when its worker died: %+v", arrivals[0])
		for _, a := range arrivals {
			assert.Equal(t, runID, a.Key, "every call of the run carries the run's key")
		}
		assert.Equal(t, 1, s.Endpoint.Effects()[runID], "effects at the endpoint")
		assert.Equal(t, 1, rep.ByStatus[domain.StatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestJobKillClaimHolder kills the worker that holds a run's claim while the
// run is claimed but not yet called, and while it waits for a retry. The other
// worker is paused until the kill, so the dead worker is the only owner.
func TestJobKillClaimHolder(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()

	s := Start(t, Config{
		Processes: jobKillProcesses(map[string]string{crashpoint.EnvVar: string(crashpoint.WorkerAfterClaim)}),
		Endpoint:  EndpointConfig{Dedupe: true},
	})
	gate := s.NewGate()
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "claim-holder"}, JobOptions{EndpointURL: gate.URL()})
	require.NoError(t, err)
	owner, survivor := s.Process("worker-1"), s.Process("worker-2")
	accepted := make(map[string]string)

	// killOwner triggers one run with only the owner polling, waits for the
	// owner to die at its armed kill point, and returns the run and the kill
	// time.
	killOwner := func(t *testing.T, key string, point crashpoint.Point) (string, time.Time) {
		t.Helper()
		require.NoError(t, survivor.Pause())
		runID, err := s.TriggerRun(ctx, jobID, key)
		require.NoError(t, err)
		accepted[key] = runID
		wctx, wcancel := context.WithTimeout(ctx, time.Minute)
		defer wcancel()
		require.NoError(t, waitExit(wctx, owner))
		killedAt := time.Now()
		require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")
		require.Positive(t, owner.CrashpointHits()[point], "kill point %s did not fire", point)
		require.NoError(t, survivor.Resume())
		return runID, killedAt
	}

	t.Run("DUR-019 a survivor takes over a claimed run whose worker died before the call", func(t *testing.T) {
		runID, killedAt := killOwner(t, "claim-1", crashpoint.WorkerAfterClaim)
		arrivals, err := gate.WaitCalls(ctx, 1)
		require.NoError(t, err)
		failover := arrivals[0].At.Sub(killedAt)
		_, err = s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		t.Logf("DUR-019 claimed run: first progress by the survivor %s after the kill", failover.Round(time.Millisecond))

		snap, err := readRunSnapshot(ctx, s, runID)
		require.NoError(t, err)
		assert.Equal(t, string(domain.StatusCompleted), snap.Status)
		takeoverBar(t, failover, "failover bar")
		assert.Equal(t, 1, s.Endpoint.Effects()[runID])
	})

	t.Run("DUR-019 a survivor takes over a run waiting for its retry whose worker died", func(t *testing.T) {
		owner.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerAfterRetrySchedule))
		require.NoError(t, owner.Start(ctx))
		gate.Fail(true)
		before := len(gate.Calls())
		runID, killedAt := killOwner(t, "retry-wait-1", crashpoint.WorkerAfterRetrySchedule)
		gate.Fail(false)
		arrivals, err := gate.WaitCalls(ctx, before+2)
		require.NoError(t, err)
		failover := arrivals[before+1].At.Sub(killedAt)
		_, err = s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		t.Logf("DUR-019 waiting run: first progress by the survivor %s after the kill", failover.Round(time.Millisecond))

		snap, err := readRunSnapshot(ctx, s, runID)
		require.NoError(t, err)
		assert.Equal(t, string(domain.StatusCompleted), snap.Status)
		takeoverBar(t, failover, "failover bar")
		assert.Equal(t, 1, s.Endpoint.Effects()[runID])
	})

	owner.SetEnv(crashpoint.EnvVar, "")
	require.NoError(t, owner.Start(ctx))
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("runs: %s", rep)
	assert.Empty(t, rep.Problems(), rep.String())
}

// TestJobDatabaseOutage takes the stack database down three times under a
// steady load, as a primary failover does: every connection closes, in-flight
// transactions roll back, and new connections fail until it is back.
func TestJobDatabaseOutage(t *testing.T) {
	const outages = 3
	const down = 5 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 50 * time.Millisecond}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "db-outage"})
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
	var terminated int
	for range outages {
		time.Sleep(3 * time.Second)
		stats, err := s.DatabaseOutage(ctx, down)
		require.NoError(t, err)
		terminated += stats.Terminated
	}
	time.Sleep(3 * time.Second)
	accepted, failed := load.Stop()

	var exited []string
	for _, p := range s.Processes() {
		if !p.Running() {
			exited = append(exited, p.Name())
			require.NoError(t, p.Start(ctx))
		}
	}
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("%d outages of %s closed %d connections; runs: %s", outages, down, terminated, rep)

	t.Run("DUR-020 a database failover while jobs run loses no run and repeats no effect", func(t *testing.T) {
		require.Positive(t, terminated, "the outage closed no connection")
		assert.Empty(t, exited, "processes that exited instead of reconnecting")
		assert.Empty(t, failed, "trigger keys that never got a run ID")
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestJobStalledWorker pauses the worker that holds a run's call past the
// stale threshold, lets the run finish on the other worker, then resumes the
// stalled worker with the endpoint's reply waiting in its socket.
func TestJobStalledWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	gate := s.NewGate()
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "stalled"}, JobOptions{EndpointURL: gate.URL()})
	require.NoError(t, err)
	stalled, survivor := s.Process("worker-1"), s.Process("worker-2")

	require.NoError(t, survivor.Pause())
	gate.Hold()
	runID, err := s.TriggerRun(ctx, jobID, "stalled-1")
	require.NoError(t, err)
	_, err = gate.WaitCalls(ctx, 1)
	require.NoError(t, err)

	// The survivor runs again before the stalled worker is paused, so the
	// pause cannot catch the stalled worker inside a reaper cycle.
	require.NoError(t, survivor.Resume())
	require.NoError(t, s.PauseOutsideReaperCycle(ctx, stalled))
	pausedAt := time.Now()
	gate.Release()

	_, err = s.WaitRunStatus(ctx, runID, isTerminal)
	require.NoError(t, err)
	before, err := readRunSnapshot(ctx, s, runID)
	require.NoError(t, err)
	callsBefore := len(gate.Calls())

	require.NoError(t, stalled.Resume())
	t.Logf("worker-1 paused %s", time.Since(pausedAt).Round(time.Millisecond))
	time.Sleep(10 * time.Second)
	after, err := readRunSnapshot(ctx, s, runID)
	require.NoError(t, err)
	arrivals := gate.Calls()
	t.Logf("before resume: %+v; after resume: %+v; calls: %+v", before, after, arrivals)

	t.Run("DUR-021 a stalled worker's late reply changes no run history and repeats no effect", func(t *testing.T) {
		assert.Equal(t, string(domain.StatusCompleted), before.Status)
		assert.Equal(t, before, after, "run history changed after the stalled worker resumed")
		assert.Len(t, arrivals, callsBefore, "the stalled worker called the endpoint again")
		assert.Equal(t, []string{runID, runID}, keysOf(arrivals), "both calls carry the run's key")
		assert.Equal(t, 1, s.Endpoint.Effects()[runID], "effects at the endpoint")
		assert.True(t, stalled.Running(), "the stalled worker exited after resume")
	})

	rep, err := s.WaitFinished(ctx, map[string]string{"stalled-1": runID}, recoveryBound)
	require.NoError(t, err)
	assert.Empty(t, rep.Problems(), rep.String())
}

// TestJobGracefulDrain sends SIGTERM to a worker while it runs jobs: once
// with short calls that finish inside the drain timeout, once with a call held
// past it.
func TestJobGracefulDrain(t *testing.T) {
	// drainGrace is the harness WORKER_DRAIN_TIMEOUT plus time to exit.
	const drainGrace = 15 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	s := Start(t, Config{
		Processes: jobKillProcesses(nil),
		Endpoint:  EndpointConfig{Dedupe: true, MaxLatency: 2 * time.Second},
	})
	draining, other := s.Process("worker-1"), s.Process("worker-2")
	accepted := make(map[string]string)

	t.Run("DUR-022 in-flight jobs finish inside the drain grace and nothing is lost", func(t *testing.T) {
		jobID, err := s.CreateJob(ctx, JobSpec{Name: "drain-short"})
		require.NoError(t, err)
		load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20, KeyPrefix: "drain"})
		time.Sleep(3 * time.Second)
		runs, err := s.Runs(ctx)
		require.NoError(t, err)
		inFlight := 0
		for _, r := range runs {
			if r.Status == domain.StatusExecuting {
				inFlight++
			}
		}
		start := time.Now()
		tctx, tcancel := context.WithTimeout(ctx, drainGrace)
		termErr := draining.Terminate(tctx)
		tcancel()
		drained := time.Since(start)
		require.NoError(t, draining.Start(ctx))
		time.Sleep(2 * time.Second)
		got, failed := load.Stop()
		for k, v := range got {
			accepted[k] = v
		}
		rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
		require.NoError(t, err)
		t.Logf("%d runs executing at SIGTERM; worker exited %s after SIGTERM; runs: %s", inFlight, drained.Round(time.Millisecond), rep)

		require.Positive(t, inFlight, "no run was in flight at SIGTERM")
		require.NoError(t, termErr, "the worker did not exit inside the drain grace")
		assert.Empty(t, failed)
		assert.Empty(t, rep.Problems(), rep.String())
	})

	t.Run("DUR-022 a call that outlasts the drain grace is handed back and replayed", func(t *testing.T) {
		gate := s.NewGate()
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "drain-long", TimeoutSecs: 120}, JobOptions{EndpointURL: gate.URL()})
		require.NoError(t, err)
		require.NoError(t, other.Pause())
		gate.Hold()
		runID, err := s.TriggerRun(ctx, jobID, "drain-long-1")
		require.NoError(t, err)
		accepted["drain-long-1"] = runID
		_, err = gate.WaitCalls(ctx, 1)
		require.NoError(t, err)

		start := time.Now()
		tctx, tcancel := context.WithTimeout(ctx, 2*drainGrace)
		termErr := draining.Terminate(tctx)
		tcancel()
		drained := time.Since(start)
		actx, acancel := context.WithTimeout(ctx, 10*time.Second)
		abandonErr := gate.WaitAbandoned(actx, 0)
		acancel()
		require.NoError(t, other.Resume())
		gate.Release()
		_, err = s.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		require.NoError(t, draining.Start(ctx))
		snap, err := readRunSnapshot(ctx, s, runID)
		require.NoError(t, err)
		arrivals := gate.Calls()
		t.Logf("worker exited %s after SIGTERM with a held call; run: %+v; calls: %+v", drained.Round(time.Millisecond), snap, arrivals)

		require.NoError(t, termErr, "the worker did not exit after the drain timeout")
		assert.Less(t, drained, drainGrace, "the drain outlasted its grace")
		require.GreaterOrEqual(t, len(arrivals), 2, "the run was not replayed")
		require.NoError(t, abandonErr, "the held call was not cut by the drain: %+v", arrivals[0])
		assert.Equal(t, string(domain.StatusCompleted), snap.Status)
		assert.Equal(t, 1, s.Endpoint.Effects()[runID])
	})

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	assert.Empty(t, rep.Problems(), rep.String())
}

// TestJobCronOverlapUnderCrash runs three every-minute schedules, one per
// overlap policy, whose calls the gate holds so each run stays active across
// fire times, and kills a worker just after each fire time.
func TestJobCronOverlapUnderCrash(t *testing.T) {
	// cronFireLostBug names the unfiled miss behind a fire time that made no
	// run after a worker kill 50 ms past it (DUR-057).
	const cronFireLostBug = "DUR-057, unfiled"
	const fires = 3
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	gate := s.NewGate()
	gate.Hold()
	jobs := make(map[domain.CronOverlapPolicy]string)
	for _, policy := range []domain.CronOverlapPolicy{domain.OverlapPolicySkip, domain.OverlapPolicyAllow, domain.OverlapPolicyCancelRunning} {
		jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "cron-" + strings.ReplaceAll(string(policy), "_", "-"), TimeoutSecs: 300}, JobOptions{
			EndpointURL: gate.URL(),
			Fields:      map[string]any{"cron": "* * * * *", "cron_overlap_policy": string(policy)},
		})
		require.NoError(t, err)
		jobs[policy] = jobID
	}

	// Kill one worker just after each fire time, while the schedulers fire,
	// then restart it. The other worker keeps its scheduler up.
	victims := []*Process{s.Process("worker-1"), s.Process("worker-2")}
	for i := range fires {
		next := time.Now().Truncate(time.Minute).Add(time.Minute)
		time.Sleep(time.Until(next) + 50*time.Millisecond)
		victim := victims[i%len(victims)]
		require.NoError(t, victim.Kill())
		require.NoError(t, victim.Start(ctx))
	}
	// Let the last fire land and runs move after the restart.
	time.Sleep(10 * time.Second)

	runsOf := func(policy domain.CronOverlapPolicy) []RunState {
		runs, err := s.JobRuns(ctx, jobs[policy])
		require.NoError(t, err)
		return runs
	}
	skip, allow, cancelRunning := runsOf(domain.OverlapPolicySkip), runsOf(domain.OverlapPolicyAllow), runsOf(domain.OverlapPolicyCancelRunning)
	t.Logf("skip: %+v", skip)
	t.Logf("allow: %+v", allow)
	t.Logf("cancel_running: %+v", cancelRunning)

	// skipIfFiresLost skips a policy row that cannot observe an overlap because
	// the kill at its fire times lost all but one fire: the lost fires are the
	// engine miss DUR-057 describes below, asserted only in strict mode.
	skipIfFiresLost := func(t *testing.T, runs []RunState) {
		t.Helper()
		if len(runs) < 2 && !knownMiss(t, cronFireLostBug) {
			t.Skipf("%d of %d fires made a run, too few to observe the overlap policy", len(runs), fires)
		}
	}

	// A fire time that made no run was lost to the kill at that fire time.
	// That is DUR-057's failure, so it is recorded here and not held against
	// the overlap policy. claimed counts the lost fires whose durable fire key
	// committed anyway.
	claimedFires := func(policy domain.CronOverlapPolicy) int {
		var n int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*)::int FROM idempotency_keys WHERE project_id = $1 AND key LIKE $2`,
			s.ProjectID(), "cron:job:"+jobs[policy]+":%").Scan(&n))
		return n
	}
	for policy, runs := range map[domain.CronOverlapPolicy][]RunState{domain.OverlapPolicyAllow: allow, domain.OverlapPolicyCancelRunning: cancelRunning} {
		if missing := fires - len(runs); missing > 0 {
			t.Logf("DUR-057 finding: %s: %d of %d fire times with a worker killed 50 ms after the fire made no run; fire keys claimed: %d, runs: %d",
				policy, missing, fires, claimedFires(policy), len(runs))
		}
	}

	t.Run("DUR-059 skip makes no second run while one is active, across crashes mid-fire", func(t *testing.T) {
		assert.Len(t, skip, 1, "runs of the skip schedule")
	})

	t.Run("DUR-059 allow runs overlapping fires and makes no fire time twice, across crashes mid-fire", func(t *testing.T) {
		skipIfFiresLost(t, allow)
		require.GreaterOrEqual(t, len(allow), 2, "runs of the allow schedule")
		active := 0
		seen := make(map[string]int)
		for _, r := range allow {
			seen[r.TriggerKey]++
			if !r.Status.IsTerminal() {
				active++
			}
		}
		assert.GreaterOrEqual(t, active, 2, "allow did not let runs overlap")
		for key, n := range seen {
			assert.Equal(t, 1, n, "fire key %s made more than one run", key)
		}
	})

	t.Run("DUR-059 cancel_running keeps one active run and cancels the older ones, across crashes mid-fire", func(t *testing.T) {
		skipIfFiresLost(t, cancelRunning)
		require.GreaterOrEqual(t, len(cancelRunning), 2, "runs of the cancel_running schedule")
		active := 0
		for _, r := range cancelRunning[:len(cancelRunning)-1] {
			assert.Equal(t, domain.StatusCanceled, r.Status, "older run %s", r.ID)
		}
		for _, r := range cancelRunning {
			if !r.Status.IsTerminal() {
				active++
			}
		}
		assert.Equal(t, 1, active, "active runs of the cancel_running schedule")
	})

	// Stop the schedules so no new run starts while the rest finish.
	for _, jobID := range jobs {
		_, err := s.DB.Exec(ctx, `UPDATE jobs SET cron = NULL WHERE id = $1`, jobID)
		require.NoError(t, err)
	}
	gate.Release()
}

// TestJobRunWithoutReadyEvent kills the gateway after it moved a dead
// worker's run back to queued and before it sent the run's ready event, which
// leaves a queued run that no executor can claim until the ready-run
// reconciler finds it.
func TestJobRunWithoutReadyEvent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), readyRunReconcileBound+3*time.Minute)
	defer cancel()
	g := startGatewayStack(ctx, t, 1)
	// The default start deadline (job timeout plus 60 s) expires a stuck
	// queued run before the reconciler's first tick, so this job gets an hour.
	jobID, err := g.CreateJobWith(ctx, JobSpec{Name: "worker-job-long-ttl", TimeoutSecs: 60}, JobOptions{
		Fields: map[string]any{"execution_mode": "worker", "queue_name": workerQueue, "run_ttl_secs": 3600},
	})
	require.NoError(t, err)
	gw := g.Process("gateway-1")
	gw.SetEnv(crashpoint.EnvVar, string(crashpoint.QueueBeforeEnqueueExisting))
	require.NoError(t, gw.Restart(ctx))

	dying := g.worker(ctx, t, "worker-dying", g.addrs, func(c *WorkerClientConfig) { c.NoReconnect = true })
	dying.Hold()
	runID, err := g.TriggerRun(ctx, jobID, "no-ready-1")
	require.NoError(t, err)
	_, err = dying.WaitTasks(ctx, 1)
	require.NoError(t, err)

	dying.Kill()
	wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
	require.NoError(t, waitExit(wctx, gw), "the gateway did not die re-sending the run")
	wcancel()
	require.Positive(t, gw.CrashpointHits()[crashpoint.QueueBeforeEnqueueExisting])
	gw.UnsetEnv(crashpoint.EnvVar)
	require.NoError(t, gw.Start(ctx))
	restartedAt := time.Now()

	var stuckStatus string
	var markers int
	require.NoError(t, g.DB.QueryRow(ctx, `
		SELECT rs.status,
		       (SELECT count(*) FROM strait_pgque_ready_events e WHERE e.run_id = rs.run_id AND e.ready_generation = rs.ready_generation)::int
		FROM job_run_read_state rs WHERE rs.run_id = $1`, runID).Scan(&stuckStatus, &markers))
	t.Logf("after the kill: run %s is %s with %d ready events for its generation", runID, stuckStatus, markers)
	t.Logf("reconciler conditions after the kill: %s", reconcileConditions(ctx, t, g.Stack, runID))
	survivor := g.worker(ctx, t, "worker-survivor", g.addrs, nil)

	rctx, rcancel := context.WithTimeout(ctx, readyRunReconcileBound)
	status, waitErr := g.WaitRunStatus(rctx, runID, isTerminal)
	rcancel()
	recovered := time.Since(restartedAt)
	var reconcilerLog bool
	for _, line := range gw.LogTail() {
		if strings.Contains(line, "re-emitted pgque ready runs") {
			reconcilerLog = true
		}
	}
	tasks := tasksFor(runID, dying, survivor)
	t.Logf("run %s %s after the gateway restart; reconciler log seen: %v; tasks: %+v", status, recovered.Round(time.Second), reconcilerLog, tasks)
	if waitErr != nil {
		t.Logf("DUR-060 finding: reconciler conditions while the run stayed stuck: %s", reconcileConditions(ctx, t, g.Stack, runID))
	}

	t.Run("DUR-060 the ready-run reconciler re-sends a queued run that has no ready event", func(t *testing.T) {
		require.Equal(t, string(domain.StatusQueued), stuckStatus, "the kill must leave the run queued")
		require.Zero(t, markers, "the kill must leave the run without a ready event")
		require.NoError(t, waitErr, "the run stayed stuck")
		assert.Equal(t, domain.StatusCompleted, status)
		assert.True(t, reconcilerLog, "the gateway did not log the ready-run reconciler re-sending the run")
		assert.Equal(t, 1, answered(tasks), "results for the run")
	})
}

// reconcileConditions evaluates, for one run, each condition the ready-run
// reconciler's query (queue.PgQueQueue.ReconcileReadyRuns) puts on a run it
// re-sends, so a run it skips names the condition that excludes it.
func reconcileConditions(ctx context.Context, t *testing.T, s *Stack, runID string) string {
	t.Helper()
	var status string
	var hasState, claimed, terminal, emitted, enabled, paused, due, retryDue, retryBlocked bool
	err := s.DB.QueryRow(ctx, `
		SELECT rs.status,
		       EXISTS (SELECT 1 FROM job_run_state s WHERE s.run_id = rs.run_id),
		       EXISTS (SELECT 1 FROM job_run_active_claims c WHERE c.run_id = rs.run_id AND c.ready_generation = rs.ready_generation),
		       EXISTS (SELECT 1 FROM job_run_terminal_state x WHERE x.run_id = rs.run_id),
		       EXISTS (SELECT 1 FROM strait_pgque_ready_events e WHERE e.run_id = rs.run_id AND e.ready_generation = rs.ready_generation),
		       COALESCE(rs.job_enabled, true),
		       COALESCE(rs.job_paused, false),
		       rs.scheduled_at IS NULL OR rs.scheduled_at <= NOW(),
		       rs.next_retry_at IS NULL OR rs.next_retry_at <= NOW(),
		       strait_run_retry_blocked(rs.run_id)
		FROM job_run_read_state rs WHERE rs.run_id = $1`, runID).Scan(
		&status, &hasState, &claimed, &terminal, &emitted, &enabled, &paused, &due, &retryDue, &retryBlocked)
	if err != nil {
		return fmt.Sprintf("read failed: %v", err)
	}
	return fmt.Sprintf("status=%s has_state=%v claimed=%v terminal=%v ready_event=%v job_enabled=%v job_paused=%v scheduled_due=%v retry_due=%v retry_blocked=%v",
		status, hasState, claimed, terminal, emitted, enabled, paused, due, retryDue, retryBlocked)
}

// TestJobCountersAfterKills runs a kill loop over a concurrency-limited job
// and a job whose calls always fail into dead_letter, then compares the
// active and dead_letter counter tables with the run table.
func TestJobCountersAfterKills(t *testing.T) {
	const kills = 40
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()

	armed := map[string]string{crashpoint.EnvVar: "*=0.02"}
	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api", Mode: ModeAPI},
			{Name: "worker-1", Mode: ModeWorker, Env: armed},
			{Name: "worker-2", Mode: ModeWorker, Env: armed},
		},
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 50 * time.Millisecond},
	})
	limited, err := s.CreateJobWith(ctx, JobSpec{Name: "limited"}, JobOptions{Fields: map[string]any{"max_concurrency": 5}})
	require.NoError(t, err)
	gate := s.NewGate()
	gate.Fail(true)
	doomed, err := s.CreateJobWith(ctx, JobSpec{Name: "doomed", MaxAttempts: 2}, JobOptions{EndpointURL: gate.URL()})
	require.NoError(t, err)

	limitedLoad := s.StartLoad(ctx, LoadConfig{JobID: limited, Rate: 15, KeyPrefix: "limited"})
	doomedLoad := s.StartLoad(ctx, LoadConfig{JobID: doomed, Rate: 5, KeyPrefix: "doomed"})
	stats, killErr := RunKills(ctx, KillPlan{Kills: kills, Targets: s.Processes()})
	accepted, _ := limitedLoad.Stop()
	doomedAccepted, _ := doomedLoad.Stop()
	require.NoError(t, killErr, stats.String())
	for k, v := range doomedAccepted {
		accepted[k] = v
	}
	// The doomed job's calls always fail into the dead letter queue, and runs of
	// either job can expire after many lost attempts.
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound, AllowAnyTerminal())
	require.NoError(t, err)
	t.Logf("kill loop: %s", stats)
	t.Logf("runs: %s", rep)

	var activeDrift, activeRows int
	require.NoError(t, s.DB.QueryRow(ctx, `
		WITH truth AS (
		    SELECT s.job_id, COALESCE(s.concurrency_key, '') AS concurrency_key, COUNT(*)::int AS count
		    FROM job_run_state s
		    JOIN job_run_active_claims claim ON claim.run_id = s.run_id AND claim.ready_generation = s.ready_generation
		    LEFT JOIN job_run_terminal_state terminal ON terminal.run_id = s.run_id
		    WHERE terminal.run_id IS NULL AND s.job_id = $1
		    GROUP BY s.job_id, COALESCE(s.concurrency_key, '')
		)
		SELECT COALESCE(SUM(ABS(COALESCE(t.count, 0) - COALESCE(c.count, 0))), 0)::int,
		       (SELECT count(*) FROM job_active_counts WHERE job_id = $1 AND count <> 0)::int
		FROM truth t
		FULL OUTER JOIN (SELECT * FROM job_active_counts WHERE job_id = $1) c
		  ON c.job_id = t.job_id AND c.concurrency_key = t.concurrency_key`, limited).Scan(&activeDrift, &activeRows))

	var deadLetterRuns, deadLetterCounted int
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT
		    (SELECT count(*) FROM job_runs jr JOIN job_run_read_state rs ON rs.run_id = jr.id
		     WHERE jr.project_id = $1 AND rs.status = 'dead_letter')::int,
		    (SELECT COALESCE(SUM(count), 0) FROM dlq_counts WHERE project_id = $1)::int`, s.ProjectID()).Scan(&deadLetterRuns, &deadLetterCounted))
	t.Logf("active counter drift %d (%d nonzero rows); dead_letter runs %d, counted %d", activeDrift, activeRows, deadLetterRuns, deadLetterCounted)

	byJob := make(map[string]map[domain.RunStatus]int)
	for name, jobID := range map[string]string{"limited": limited, "doomed": doomed} {
		runs, err := s.JobRuns(ctx, jobID)
		require.NoError(t, err)
		byJob[name] = make(map[domain.RunStatus]int)
		for _, r := range runs {
			byJob[name][r.Status]++
		}
	}
	t.Logf("run states per job: %v", byJob)
	// A leaked active count holds the job at its limit until the hourly
	// counter reconciler runs, so its queued runs expire.
	if activeDrift != 0 || activeRows != 0 {
		t.Logf("DUR-062 finding: after %d kills the limited job's active count is off by %d with no run active (%d nonzero counter rows); run states %v",
			kills, activeDrift, activeRows, byJob["limited"])
	}
	t.Run("DUR-062 the active counter returns to zero after crashes", func(t *testing.T) {
		knownFailure(t, "strait-v2-plan#22")
		assert.Zero(t, activeDrift, "active counter drift with no run active")
		assert.Zero(t, activeRows, "nonzero active counter rows with no run active")
	})

	t.Run("DUR-062 the dead_letter counter equals the run table after crashes", func(t *testing.T) {
		require.Positive(t, rep.ByStatus[domain.StatusDeadLetter], "no run reached dead_letter")
		require.Positive(t, stats.Crashpoint, "no kill point fired: %s", stats)
		assert.Equal(t, deadLetterRuns, deadLetterCounted, "dead_letter counter drift")
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestJobTriggerKilledBetweenRunAndReadyEvent kills the API inside the
// trigger transaction, after the run row is written and before its PgQue ready
// event, then retries the trigger with the same key.
func TestJobTriggerKilledBetweenRunAndReadyEvent(t *testing.T) {
	const keys = 5
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "trigger-tx"})
	require.NoError(t, err)
	api := s.Process("api")
	api.SetEnv(crashpoint.EnvVar, string(crashpoint.QueueBeforeReadyEvent))

	accepted := make(map[string]string)
	rowsAfterKill := make([]int, 0, keys)
	orphanEvents := make([]int, 0, keys)
	for i := range keys {
		key := fmt.Sprintf("tx-%d", i)
		require.NoError(t, api.Restart(ctx))
		res, err := s.TriggerOnce(ctx, jobID, key)
		require.Error(t, err, "the API answered %+v instead of dying", res)
		wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
		require.NoError(t, waitExit(wctx, api))
		wcancel()

		var rows, orphans int
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT (SELECT count(*) FROM job_runs WHERE job_id = $1 AND (idempotency_key = $2 OR payload->>'key' = $2))::int,
			       (SELECT count(*) FROM strait_pgque_ready_events e LEFT JOIN job_runs r ON r.id = e.run_id WHERE r.id IS NULL)::int`,
			jobID, key).Scan(&rows, &orphans))
		rowsAfterKill = append(rowsAfterKill, rows)
		orphanEvents = append(orphanEvents, orphans)

		api.SetEnv(crashpoint.EnvVar, "")
		require.NoError(t, api.Start(ctx))
		runID, err := s.TriggerRun(ctx, jobID, key)
		require.NoError(t, err)
		accepted[key] = runID
		api.SetEnv(crashpoint.EnvVar, string(crashpoint.QueueBeforeReadyEvent))
	}
	api.UnsetEnv(crashpoint.EnvVar)
	require.NoError(t, api.Restart(ctx))
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("run rows after each kill: %v; orphan ready events after each kill: %v; kill point hits: %v; runs: %s",
		rowsAfterKill, orphanEvents, api.CrashpointHits(), rep)

	t.Run("DUR-013 a kill between the run row and its ready event leaves neither, and the retry makes one run", func(t *testing.T) {
		assert.Equal(t, keys, api.CrashpointHits()[crashpoint.QueueBeforeReadyEvent], "kill point hits")
		assert.Equal(t, slices.Repeat([]int{0}, keys), rowsAfterKill, "run rows left by a killed trigger")
		assert.Equal(t, slices.Repeat([]int{0}, keys), orphanEvents, "ready events with no run row")
		assert.Equal(t, keys, rep.ByStatus[domain.StatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestJobTriggerResponseLost kills the API after the trigger committed its run
// and before the idempotency middleware saved the result on the key, then
// retries with the same key.
func TestJobTriggerResponseLost(t *testing.T) {
	const retries = 10
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "response-lost"})
	require.NoError(t, err)
	api := s.Process("api")
	api.SetEnv(crashpoint.EnvVar, string(crashpoint.APIBeforeIdempotencyComplete))
	require.NoError(t, api.Restart(ctx))

	const key = "lost-1"
	res, err := s.TriggerOnce(ctx, jobID, key)
	require.Error(t, err, "the API answered %+v instead of dying", res)
	wctx, wcancel := context.WithTimeout(ctx, 30*time.Second)
	require.NoError(t, waitExit(wctx, api))
	wcancel()
	require.Equal(t, 1, api.CrashpointHits()[crashpoint.APIBeforeIdempotencyComplete])
	api.UnsetEnv(crashpoint.EnvVar)
	require.NoError(t, api.Start(ctx))

	runs, err := s.JobRuns(ctx, jobID)
	require.NoError(t, err)
	require.Len(t, runs, 1, "the trigger must have committed its run before the kill")
	runID := runs[0].ID

	statuses := make(map[int]int)
	var learned string
	for range retries {
		res, err := s.TriggerOnce(ctx, jobID, key)
		require.NoError(t, err)
		statuses[res.Status]++
		if res.RunID != "" {
			learned = res.RunID
		}
		time.Sleep(time.Second)
	}
	rep, err := s.WaitFinished(ctx, map[string]string{key: runID}, recoveryBound)
	require.NoError(t, err)
	t.Logf("DUR-079 finding: %d retries with key %s over %d s got statuses %v; run %s exists and is %v",
		retries, key, retries, statuses, runID, rep.ByStatus)

	t.Run("DUR-079 the lost response made exactly one run and it finished", func(t *testing.T) {
		// Read again after the retries: the run list read before them is the
		// one the require above already proved, and says nothing about whether a
		// retry with the key made a second run.
		after, err := s.JobRuns(ctx, jobID)
		require.NoError(t, err)
		require.Len(t, after, 1, "retries with the lost key made another run: %+v", after)
		assert.Equal(t, runID, after[0].ID, "the run is the one the killed trigger committed")
		assert.Equal(t, 1, rep.ByStatus[domain.StatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
	t.Run("DUR-079 a retry after the API died before saving the key result returns the run", func(t *testing.T) {
		assert.Equal(t, runID, learned, "no retry returned the run ID; statuses %v", statuses)
		assert.Zero(t, statuses[409], "retries got 409: %v", statuses)
	})
}

// workerQueue is the queue every worker-mode job and fake worker uses.
const workerQueue = "crash"

// gatewayStack starts n gateway processes, a worker-mode job, and an API key
// for fake workers.
type gatewayStack struct {
	*Stack
	addrs  []string
	apiKey string
	jobID  string
}

func startGatewayStack(ctx context.Context, t *testing.T, n int) gatewayStack {
	t.Helper()
	specs, addrs, err := GatewayProcesses(n)
	require.NoError(t, err)
	s := Start(t, Config{Processes: specs, Endpoint: EndpointConfig{Dedupe: true}})
	key, err := s.CreateAPIKey(ctx, "crash-worker", []string{WorkerScope})
	require.NoError(t, err)
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "worker-job", TimeoutSecs: 60}, JobOptions{
		Fields: map[string]any{"execution_mode": "worker", "queue_name": workerQueue},
	})
	require.NoError(t, err)
	return gatewayStack{Stack: s, addrs: addrs, apiKey: key, jobID: jobID}
}

func (g gatewayStack) worker(ctx context.Context, t *testing.T, id string, addrs []string, mutate func(*WorkerClientConfig)) *WorkerClient {
	t.Helper()
	cfg := WorkerClientConfig{Addrs: addrs, APIKey: g.apiKey, WorkerID: id, Queue: workerQueue}
	if mutate != nil {
		mutate(&cfg)
	}
	w := StartWorkerClient(ctx, cfg)
	t.Cleanup(w.Stop)
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	require.NoError(t, w.WaitStreams(wctx, 1), "worker %s did not connect", id)
	return w
}

// tasksFor returns the tasks of one run across workers.
func tasksFor(runID string, workers ...*WorkerClient) []Task {
	var out []Task
	for _, w := range workers {
		for _, task := range w.Tasks() {
			if task.RunID == runID {
				out = append(out, task)
			}
		}
	}
	return out
}

func answered(tasks []Task) int {
	n := 0
	for _, task := range tasks {
		if task.Answered {
			n++
		}
	}
	return n
}

// TestJobWorkerKilled kills a connected worker while it holds a worker-mode
// run, with a second worker connected to take the retry.
func TestJobWorkerKilled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, 1)

	dying := g.worker(ctx, t, "worker-dying", g.addrs, nil)
	dying.Hold()
	runID, err := g.TriggerRun(ctx, g.jobID, "worker-killed-1")
	require.NoError(t, err)
	_, err = dying.WaitTasks(ctx, 1)
	require.NoError(t, err)
	survivor := g.worker(ctx, t, "worker-survivor", g.addrs, nil)

	dying.Kill()
	killedAt := time.Now()
	retried, err := survivor.WaitTasks(ctx, 1)
	require.NoError(t, err)
	status, err := g.WaitRunStatus(ctx, runID, isTerminal)
	require.NoError(t, err)
	tasks := tasksFor(runID, dying, survivor)
	t.Logf("retry reached the second worker %s after the kill; tasks: %+v", retried[0].At.Sub(killedAt).Round(time.Millisecond), tasks)

	t.Run("DUR-047 a killed worker's attempt is lost and retried with the same key", func(t *testing.T) {
		assert.Equal(t, domain.StatusCompleted, status)
		// Each worker's own ledger is read, not the tasks filtered by run ID:
		// the filter would make "the retry carries the run's key" true by
		// construction. Only this run was triggered, so any other key in
		// either ledger is a task for a run nobody asked for.
		lostTasks, retryTasks := dying.Tasks(), survivor.Tasks()
		require.Len(t, lostTasks, 1, "the killed worker's assignments")
		require.Len(t, retryTasks, 1, "the survivor's assignments")
		lost, retry := lostTasks[0], retryTasks[0]
		assert.Equal(t, runID, lost.RunID, "the lost attempt is the run's")
		assert.Equal(t, runID, retry.RunID, "the retry carries the run's key")
		assert.False(t, lost.Answered, "the killed worker answered")
		assert.True(t, retry.Answered, "the survivor did not answer the retry")
		assert.Greater(t, retry.Attempt, lost.Attempt, "the retry is a new attempt")
		assert.NotEqual(t, lost.AssignmentID, retry.AssignmentID, "the retry is a new assignment")
		snap, err := readRunSnapshot(ctx, g.Stack, runID)
		require.NoError(t, err)
		assert.EqualValues(t, retry.Attempt, snap.Attempt, "the run's attempt is the retry's")
		assert.Equal(t, 1, answered(tasks), "results for the run")
	})
}

// TestJobGatewayKilled kills the gateway that holds a worker's stream while
// the worker runs a worker-mode run. The worker reconnects to the other
// gateway.
func TestJobGatewayKilled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
	defer cancel()
	g := startGatewayStack(ctx, t, 2)
	first := g.Process("gateway-1")

	w := g.worker(ctx, t, "worker-roaming", g.addrs, nil)
	require.Equal(t, g.addrs[0], w.Gateway())
	w.Hold()
	runID, err := g.TriggerRun(ctx, g.jobID, "gateway-killed-1")
	require.NoError(t, err)
	_, err = w.WaitTasks(ctx, 1)
	require.NoError(t, err)

	require.NoError(t, first.Kill())
	killedAt := time.Now()
	w.Release()
	require.NoError(t, w.WaitStreams(ctx, 2), "the worker did not reconnect")
	reconnected := time.Since(killedAt)
	status, err := g.WaitRunStatus(ctx, runID, isTerminal)
	require.NoError(t, err)
	finished := time.Since(killedAt)
	require.NoError(t, first.Start(ctx))
	tasks := tasksFor(runID, w)
	t.Logf("worker reconnected to %s %s after the kill; run %s %s after the kill; tasks: %+v",
		w.Gateway(), reconnected.Round(time.Millisecond), status, finished.Round(time.Millisecond), tasks)

	t.Run("DUR-041 a run in flight on a killed gateway finishes once through the other gateway", func(t *testing.T) {
		assert.Equal(t, domain.StatusCompleted, status)
		assert.Equal(t, g.addrs[1], w.Gateway(), "the worker reconnected to the other gateway")
		require.GreaterOrEqual(t, len(tasks), 2, "the attempt on the dead gateway was not retried")
		assert.Equal(t, g.addrs[0], tasks[0].Gateway)
		assert.Equal(t, g.addrs[1], tasks[len(tasks)-1].Gateway)
		assert.Equal(t, 1, answered(tasks), "results for the run")
		takeoverBar(t, finished, "failover bar")
	})
}

// TestJobWorkerResultThenDrop has the worker close its connection right
// after it sends each result.
func TestJobWorkerResultThenDrop(t *testing.T) {
	const runs = 3
	const settle = 4 * time.Minute
	ctx, cancel := context.WithTimeout(context.Background(), settle+3*time.Minute)
	defer cancel()
	g := startGatewayStack(ctx, t, 1)
	w := g.worker(ctx, t, "worker-dropping", g.addrs, nil)

	runIDs := make([]string, 0, runs)
	for i := range runs {
		w.DropAfterNextResult()
		runID, err := g.TriggerRun(ctx, g.jobID, fmt.Sprintf("result-drop-%d", i))
		require.NoError(t, err)
		runIDs = append(runIDs, runID)
		require.NoError(t, w.WaitStreams(ctx, i+2), "the worker did not reconnect after the drop")
		tasks := tasksFor(runID, w)
		require.NotEmpty(t, tasks)
		require.True(t, tasks[0].Answered, "the worker did not send its result before the drop")
	}

	type outcome struct {
		Status   string
		Attempt  int
		Tasks    int
		Answered int
	}
	sctx, scancel := context.WithTimeout(ctx, settle)
	outcomes := make(map[string]outcome, runs)
	lost := 0
	for _, runID := range runIDs {
		_, _ = g.WaitRunStatus(sctx, runID, isTerminal)
		snap, err := readRunSnapshot(ctx, g.Stack, runID)
		require.NoError(t, err)
		tasks := tasksFor(runID, w)
		outcomes[runID] = outcome{Status: snap.Status, Attempt: snap.Attempt, Tasks: len(tasks), Answered: answered(tasks)}
		if len(tasks) > 1 || snap.Attempt > 1 {
			lost++
		}
	}
	scancel()
	t.Logf("DUR-045 finding: %d of %d results sent just before the stream dropped lost to a requeue; outcomes after %s: %+v",
		lost, runs, settle, outcomes)

	// The server receives the result but hands it off on the stream's
	// context, which the drop cancels; the disconnect then requeues the task,
	// and the next dispatch fails with "result channel already registered"
	// until the first dispatch gives up, burning attempts.
	t.Run("DUR-045 a result sent just before the stream drops wins over the requeue", func(t *testing.T) {
		knownFailure(t, "strait-v2-plan#20")
		assert.Zero(t, lost, "results lost to a requeue: %+v", outcomes)
	})
}

// TestJobWorkerStaleReconnect connects a worker twice with one worker ID, so
// the second stream replaces the first, gives the new stream a run, and then
// cuts the stale first stream. Each round uses its own queue and job, so a
// run one round leaves behind cannot reach another round's worker.
func TestJobWorkerStaleReconnect(t *testing.T) {
	const rounds = 4
	const dispatchWait = 30 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()
	g := startGatewayStack(ctx, t, 1)
	noReconnect := func(queue string) func(*WorkerClientConfig) {
		return func(c *WorkerClientConfig) {
			c.NoReconnect = true
			c.Queue = queue
		}
	}

	type round struct {
		Reached bool
		// StaleTasks counts assignments the older stream got before the
		// newer one was given the run or the wait ended.
		StaleTasks  int
		TasksDuring int
		Status      string
		Attempt     int
		Answered    int
	}
	results := make([]round, 0, rounds)
	for i := range rounds {
		queue := fmt.Sprintf("crash-stale-%d", i)
		jobID, err := g.CreateJobWith(ctx, JobSpec{Name: queue, TimeoutSecs: 60}, JobOptions{
			Fields: map[string]any{"execution_mode": "worker", "queue_name": queue},
		})
		require.NoError(t, err)
		workerID := fmt.Sprintf("worker-shared-%d", i)
		stale := g.worker(ctx, t, workerID, g.addrs, noReconnect(queue))
		fresh := g.worker(ctx, t, workerID, g.addrs, noReconnect(queue))
		fresh.Hold()
		stale.Hold()
		runID, err := g.TriggerRun(ctx, jobID, queue)
		require.NoError(t, err)
		dctx, dcancel := context.WithTimeout(ctx, dispatchWait)
		_, reachErr := fresh.WaitTasks(dctx, 1)
		dcancel()
		var r round
		r.Reached = reachErr == nil
		r.StaleTasks = len(stale.Tasks())
		if r.Reached {
			stale.Kill()
			// Wait past the stale threshold so a wrong requeue would show.
			time.Sleep(8 * time.Second)
			r.TasksDuring = len(tasksFor(runID, stale, fresh))
			fresh.Release()
			_, err = g.WaitRunStatus(ctx, runID, isTerminal)
			require.NoError(t, err)
			snap, err := readRunSnapshot(ctx, g.Stack, runID)
			require.NoError(t, err)
			r.Status, r.Attempt = snap.Status, snap.Attempt
			r.Answered = answered(tasksFor(runID, stale, fresh))
		}
		stale.Kill()
		fresh.Kill()
		results = append(results, r)
	}
	missed := 0
	for _, r := range results {
		if !r.Reached {
			missed++
		}
	}
	t.Logf("rounds: %+v", results)
	if missed > 0 {
		t.Logf("DUR-046 finding: in %d of %d rounds the run did not reach the newer stream within %s after it replaced the older one; StaleTasks in the rounds above shows whether the server sent it to the older stream it closes on the second registration",
			missed, rounds, dispatchWait)
	}
	t.Run("DUR-046 every run reaches the newer stream after it replaces the older one", func(t *testing.T) {
		knownFailure(t, "strait-v2-plan#21")
		assert.Zero(t, missed, "rounds where the run never reached the newer stream: %+v", results)
	})

	t.Run("DUR-046 dropping a stale stream does not requeue work the newer stream owns", func(t *testing.T) {
		reached := 0
		for i, r := range results {
			if !r.Reached {
				continue
			}
			reached++
			assert.Equal(t, 1, r.TasksDuring, "round %d: assignments after the stale stream dropped", i)
			assert.Equal(t, string(domain.StatusCompleted), r.Status, "round %d", i)
			assert.Equal(t, 1, r.Attempt, "round %d: attempts", i)
			assert.Equal(t, 1, r.Answered, "round %d: results", i)
		}
		require.Positive(t, reached, "no round gave the newer stream its run")
	})
}

// TestJobWorkerNoCapacity gives a one-slot worker a second run while its
// slot is busy.
func TestJobWorkerNoCapacity(t *testing.T) {
	const wait = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	g := startGatewayStack(ctx, t, 1)
	w := g.worker(ctx, t, "worker-full", g.addrs, nil)
	w.Hold()

	busy, err := g.TriggerRun(ctx, g.jobID, "capacity-busy")
	require.NoError(t, err)
	_, err = w.WaitTasks(ctx, 1)
	require.NoError(t, err)
	waiting, err := g.TriggerRun(ctx, g.jobID, "capacity-waiting")
	require.NoError(t, err)

	type fields struct {
		Status    string
		Attempt   int
		StartedAt bool
		Tasks     int
	}
	read := func() fields {
		var f fields
		require.NoError(t, g.DB.QueryRow(ctx, `
			SELECT rs.status, rs.attempt, rs.started_at IS NOT NULL,
			       (SELECT count(*) FROM worker_tasks wt WHERE wt.run_id = rs.run_id)::int
			FROM job_run_read_state rs WHERE rs.run_id = $1`, waiting).Scan(&f.Status, &f.Attempt, &f.StartedAt, &f.Tasks))
		return f
	}
	time.Sleep(wait / 2)
	mid := read()
	time.Sleep(wait / 2)
	end := read()
	assignedWhileFull := len(tasksFor(waiting, w))
	w.Release()
	for _, runID := range []string{busy, waiting} {
		status, err := g.WaitRunStatus(ctx, runID, isTerminal)
		require.NoError(t, err)
		require.Equal(t, domain.StatusCompleted, status, "run %s", runID)
	}
	t.Logf("waiting run while the worker was full: at %s %+v, at %s %+v", wait/2, mid, wait, end)

	t.Run("DUR-050 a run waits with clean queued fields while the worker has no free slot, and does not spin", func(t *testing.T) {
		assert.Zero(t, assignedWhileFull, "the full worker got the run")
		assert.Equal(t, mid, end, "the waiting run changed while it waited")
		assert.Equal(t, string(domain.StatusQueued), end.Status)
		assert.False(t, end.StartedAt, "a waiting run has a start time")
		assert.Zero(t, end.Tasks, "worker task rows for a run no worker took")
		assert.Equal(t, 1, answered(tasksFor(waiting, w)), "results for the waiting run after the slot freed")
	})
}
