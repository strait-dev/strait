//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/approvals"
	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// failoverBound is the P0 bar for engine process failover (DUR-006): the time
// from a kill to the first progress by a surviving engine process.
const failoverBound = 45 * time.Second

// staleThreshold mirrors STALE_THRESHOLD in the harness environment: how long
// a claim holds without a heartbeat before another engine process may take
// the run over. It is the lease the SIGSTOP row pauses past.
const staleThreshold = 4 * time.Second

// pipelineMatrix is one stack for a pipeline kill matrix row: an API process,
// two engine processes, and a pipeline with a branch and an approval step
// whose job steps call the stack's endpoint through a call tap.
type pipelineMatrix struct {
	s    *Stack
	tap  *CallTap
	pipe Pipeline
	w1   *Process
	w2   *Process
}

func startPipelineMatrix(ctx context.Context, t *testing.T, cfg Config) pipelineMatrix {
	t.Helper()
	cfg.Processes = []ProcessSpec{
		{Name: "api", Mode: ModeAPI},
		{Name: "engine-1", Mode: ModeEngine},
		{Name: "engine-2", Mode: ModeEngine},
	}
	s := Start(t, cfg)
	watchPipelines(t, s)
	tap := s.NewCallTap()
	pipe, err := s.CreatePipeline(ctx, PipelineSpec{Name: "matrix", Approval: true, EndpointURL: tap.URL()})
	require.NoError(t, err)
	return pipelineMatrix{s: s, tap: tap, pipe: pipe, w1: s.Process("engine-1"), w2: s.Process("engine-2")}
}

// trigger returns a queue function that triggers one pipeline run.
func (m pipelineMatrix) trigger(ctx context.Context, t *testing.T, key string) func() string {
	t.Helper()
	return func() string {
		tctx, cancel := context.WithTimeout(ctx, time.Minute)
		defer cancel()
		runID, err := m.s.TriggerPipeline(tctx, m.pipe.ID, key)
		require.NoError(t, err)
		return runID
	}
}

// approval returns a queue function that approves the run's approval step
// once it waits, which queues the finish step.
func (m pipelineMatrix) approval(ctx context.Context, t *testing.T, runID string) func() string {
	t.Helper()
	return func() string {
		wctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
		defer cancel()
		_, err := m.s.WaitStep(wctx, runID, StepApprove, approvalPending)
		require.NoError(t, err)
		for {
			err = m.s.ApproveStep(wctx, runID, StepApprove)
			if err == nil || wctx.Err() != nil {
				break
			}
			_ = sleepCtx(wctx, 100*time.Millisecond)
		}
		require.NoError(t, err)
		return runID
	}
}

// pauseEngine2 pauses engine-2 so engine-1 claims whatever is queued next.
// The returned function resumes engine-2, the surviving engine process.
func (m pipelineMatrix) pauseEngine2(t *testing.T) func() {
	t.Helper()
	require.NoError(t, m.w2.Pause())
	return func() { require.NoError(t, m.w2.Resume()) }
}

// armEngine1 restarts engine-1 with one kill point armed at probability 1,
// for this incarnation only.
func (m pipelineMatrix) armEngine1(ctx context.Context, t *testing.T, point crashpoint.Point) {
	t.Helper()
	m.w1.SetEnv(crashpoint.EnvVar, string(point))
	require.NoError(t, m.w1.Restart(ctx))
	m.w1.UnsetEnv(crashpoint.EnvVar)
}

func ensureRunning(ctx context.Context, t *testing.T, procs ...*Process) {
	t.Helper()
	for _, p := range procs {
		if !p.Running() {
			require.NoError(t, p.Start(ctx))
		}
	}
}

// waitStepCall waits until the step ref of a pipeline run has a job run and a
// call for that job run is in flight at the endpoint.
func (m pipelineMatrix) waitStepCall(ctx context.Context, t *testing.T, runID, ref string) StepRunState {
	t.Helper()
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	st, err := m.s.WaitStep(wctx, runID, ref, hasJobRun)
	require.NoError(t, err)
	require.NoError(t, m.tap.WaitInFlight(wctx, st.JobRunID))
	return st
}

func hasJobRun(st StepRunState) bool { return st.JobRunID != "" }

// approvalPending reports an approval step that is open: a step run that has
// not started also shows waiting, so the pending approval row is the signal.
func approvalPending(st StepRunState) bool {
	return st.Status == domain.StepWaiting && st.Approval == approvals.StatePending
}

func stepIs(status domain.StepRunStatus) func(StepRunState) bool {
	return func(st StepRunState) bool { return st.Status == status }
}

func pipelineIs(status domain.PipelineRunStatus) func(PipelineRunState) bool {
	return func(p PipelineRunState) bool { return p.Status == status }
}

// takeover is one kill of the engine process that held a pipeline step.
type takeover struct {
	Step     string
	JobRunID string
	// MidCall is true when a call for the step was in flight at the kill.
	MidCall bool
	// FirstProgress is the time from the kill to the first call for the step
	// by another engine process; zero when none came.
	FirstProgress time.Duration
	// Finished is the time from the kill to the step's completion.
	Finished time.Duration
}

func (k takeover) String() string {
	return fmt.Sprintf("%s(mid_call=%t first_progress=%s finished=%s)", k.Step, k.MidCall,
		k.FirstProgress.Round(time.Millisecond), k.Finished.Round(time.Millisecond))
}

// observeTakeover waits for the step to complete after a kill at killAt and
// measures how long the surviving engine process took.
func (m pipelineMatrix) observeTakeover(ctx context.Context, t *testing.T, runID, ref string, killAt time.Time) takeover {
	t.Helper()
	wctx, cancel := context.WithTimeout(ctx, takeoverWait())
	defer cancel()
	st, err := m.s.WaitStep(wctx, runID, ref, stepIs(domain.StepCompleted))
	require.NoError(t, err, "step %s of pipeline run %s did not complete after the kill", ref, runID)
	k := takeover{Step: ref, JobRunID: st.JobRunID, Finished: time.Since(killAt)}
	if first, ok := m.tap.FirstStartAfter(st.JobRunID, killAt); ok {
		k.FirstProgress = first.Sub(killAt)
	}
	return k
}

// TestDUR029PipelineKillMidCall kills the engine process during a job step's
// call to the endpoint, at the root step and at the step after the approval,
// and checks that the next owner repeats the call with the same key and the
// pipeline finishes with one effect per step.
func TestDUR029PipelineKillMidCall(t *testing.T) {
	const rounds = 3
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	// A slow endpoint keeps each call in flight long enough to kill under it.
	m := startPipelineMatrix(ctx, t, Config{Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 3 * time.Second}})

	// killMidCall queues a step with engine-1 alone, SIGKILLs engine-1 while
	// the step's call is in flight, and lets engine-2 take the step over.
	killMidCall := func(ref string, queue func() string) (string, takeover) {
		resume := m.pauseEngine2(t)
		runID := queue()
		st := m.waitStepCall(ctx, t, runID, ref)
		midCall := m.tap.InFlight(st.JobRunID)
		killAt := time.Now()
		require.NoError(t, m.w1.Kill())
		resume()
		k := m.observeTakeover(ctx, t, runID, ref, killAt)
		k.MidCall = midCall
		t.Logf("pipeline run %s: %s", runID, k)
		ensureRunning(ctx, t, m.w1)
		return runID, k
	}

	kills := make([]takeover, 0, 2*rounds)
	accepted := make(map[string]string, rounds)
	for i := range rounds {
		key := fmt.Sprintf("dur029-%d", i)
		runID, k := killMidCall(StepPrepare, m.trigger(ctx, t, key))
		accepted[key] = runID
		kills = append(kills, k)
		_, k = killMidCall(StepFinish, m.approval(ctx, t, runID))
		kills = append(kills, k)
	}
	rep, err := m.s.WaitPipelinesFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("kills: %v", kills)
	t.Logf("report: %s", rep)

	t.Run("DUR-029 a call killed mid-flight is made again with the same key and the pipeline finishes", func(t *testing.T) {
		calls := ByKey(m.s.Endpoint.Calls())
		effects := m.s.Endpoint.Effects()
		for _, k := range kills {
			assert.True(t, k.MidCall, "the kill of %s landed outside the call", k.Step)
			assert.GreaterOrEqual(t, len(m.tap.CallsFor(k.JobRunID)), 2, "step %s job run %s: the call was not made again", k.Step, k.JobRunID)
			assert.NotEmpty(t, calls[k.JobRunID], "step %s job run %s: no call reached the endpoint with the run's key", k.Step, k.JobRunID)
			assert.Equal(t, 1, effects[k.JobRunID], "step %s job run %s: effects at the endpoint", k.Step, k.JobRunID)
			assert.Positive(t, k.FirstProgress, "step %s: no call after the kill", k.Step)
			takeoverBar(t, k.FirstProgress, "step "+k.Step+": takeover slower than the failover bound")
		}
		assert.Equal(t, rounds, rep.ByStatus[domain.WfStatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestDUR031PipelineClaimHolderKilled kills the engine process right after it
// claimed a pipeline step's queued job run, at the root step and at the step
// the approval releases, and kills every engine process while the pipeline
// waits on its approval. A surviving engine process must take each claim
// over within the failover bound and the pipeline must proceed.
func TestDUR031PipelineClaimHolderKilled(t *testing.T) {
	const rounds = 3
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	m := startPipelineMatrix(ctx, t, Config{Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 200 * time.Millisecond}})

	// killAfterClaim queues a step while engine-1 alone runs with the
	// after-claim kill point armed, so engine-1 dies holding the claim, and
	// lets engine-2 take the step over.
	killAfterClaim := func(ref string, queue func() string) (string, takeover) {
		resume := m.pauseEngine2(t)
		m.armEngine1(ctx, t, crashpoint.WorkerAfterClaim)
		runID := queue()
		select {
		case <-m.w1.Exited():
		case <-time.After(time.Minute):
			t.Fatalf("engine-1 did not die at %s for step %s", crashpoint.WorkerAfterClaim, ref)
		}
		killAt := time.Now()
		require.True(t, m.w1.SelfKilled(), "engine-1 exited without its kill point")
		resume()
		k := m.observeTakeover(ctx, t, runID, ref, killAt)
		t.Logf("pipeline run %s: %s", runID, k)
		ensureRunning(ctx, t, m.w1)
		return runID, k
	}

	kills := make([]takeover, 0, 2*rounds)
	accepted := make(map[string]string, rounds)
	for i := range rounds {
		key := fmt.Sprintf("dur031-%d", i)
		runID, k := killAfterClaim(StepPrepare, m.trigger(ctx, t, key))
		accepted[key] = runID
		kills = append(kills, k)

		// Every engine process dies while the run rests on its approval: the
		// step waits and its approval row exists.
		_, err := m.s.WaitStep(ctx, runID, StepApprove, approvalPending)
		require.NoError(t, err)
		require.NoError(t, KillAll(ctx, m.s.Processes()))

		_, k = killAfterClaim(StepFinish, m.approval(ctx, t, runID))
		kills = append(kills, k)
	}
	rep, err := m.s.WaitPipelinesFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("kills: %v", kills)
	t.Logf("report: %s", rep)

	t.Run("DUR-031 a surviving engine process takes over a killed claim and the pipeline proceeds", func(t *testing.T) {
		assert.Equal(t, 2*rounds, m.w1.CrashpointHits()[crashpoint.WorkerAfterClaim], "kills at the claim")
		for _, k := range kills {
			assert.Positive(t, k.FirstProgress, "step %s: no call after the kill", k.Step)
			takeoverBar(t, k.FirstProgress, "step "+k.Step+": takeover slower than the failover bound")
		}
		assert.Equal(t, rounds, rep.ByStatus[domain.WfStatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestDUR032PipelinePostgresFailover runs a pipeline load through repeated
// Postgres failovers and checks that the engine processes reconnect and every
// pipeline run completes with no lost and no repeated effect.
func TestDUR032PipelinePostgresFailover(t *testing.T) {
	const (
		failovers = 3
		outage    = 5 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true, MaxLatency: time.Second}})
	watchPipelines(t, s)
	proxy, err := s.ProxyPostgres(ctx)
	require.NoError(t, err)
	pipe, err := s.CreatePipeline(ctx, PipelineSpec{Name: "failover", Approval: true})
	require.NoError(t, err)
	starts := make(map[string]int)
	for _, p := range s.Processes() {
		starts[p.Name()] = p.Starts()
	}

	approver := s.StartApprover(ctx, 0)
	load := s.StartPipelineLoad(ctx, PipelineLoadConfig{PipelineID: pipe.ID, Rate: 4})
	inFlight := make([]int, 0, failovers)
	for range failovers {
		require.NoError(t, sleepCtx(ctx, 8*time.Second))
		pipes, err := s.PipelineRuns(ctx)
		require.NoError(t, err)
		open := 0
		for _, p := range pipes {
			if !p.Status.IsTerminal() {
				open++
			}
		}
		inFlight = append(inFlight, open)
		proxy.Failover(outage)
	}
	require.NoError(t, sleepCtx(ctx, outage+5*time.Second))
	accepted, failed := load.Stop()
	// A process that exited on its own after losing the database is a
	// finding; restart it so the rest of the row can be measured.
	var exited []string
	for _, p := range s.Processes() {
		if !p.Running() {
			exited = append(exited, p.Name())
			require.NoError(t, p.Start(ctx))
		}
	}
	rep, err := s.WaitPipelinesFinished(ctx, accepted, recoveryBound)
	approved, calls := approver.Stop()
	require.NoError(t, err)
	n, refused := proxy.Stats()
	t.Logf("failovers=%d outage=%s refused_connections=%d open pipeline runs at each failover=%v", n, outage, refused, inFlight)
	t.Logf("approver: approved=%d calls=%d", approved, calls)
	t.Logf("report: %s", rep)
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d pipeline trigger keys never got a run ID: %v", len(failed), failed)
	}

	t.Run("DUR-032 engine processes reconnect after a Postgres failover and no pipeline effect is lost or repeated", func(t *testing.T) {
		for i, open := range inFlight {
			require.Positive(t, open, "failover %d ran with no pipeline run in flight", i+1)
		}
		assert.Empty(t, exited, "processes that exited after a failover")
		for _, p := range s.Processes() {
			assert.Equal(t, starts[p.Name()], p.Starts(), "process %s restarted", p.Name())
		}
		require.Positive(t, rep.Accepted, "the load triggered no pipeline run")
		assert.Equal(t, rep.Created, rep.ByStatus[domain.WfStatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestDUR033PipelineStalledEngineProcess pauses the engine process that is
// calling the endpoint for a pipeline step past its lease, lets the other
// engine process take the step over, then resumes the paused one and checks
// that its late reply changes nothing and repeats no effect. The endpoint
// holds its answer until the process is stopped, so the process can never save
// the step's result before the pause lands.
func TestDUR033PipelineStalledEngineProcess(t *testing.T) {
	const rounds = 2
	// settle is how long the resumed engine process gets to write its late
	// reply before the history is read again: several heartbeat and reaper
	// ticks.
	const settle = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	m := startPipelineMatrix(ctx, t, Config{Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 2 * time.Second}})

	type stall struct {
		step     string
		jobRunID string
		paused   time.Duration
		before   PipelineRunState
		after    PipelineRunState
		tookOver bool
		// inFlightAtPause is true when the step's call had no answer yet at the
		// moment engine-1 was stopped.
		inFlightAtPause bool
		// callsAtResume and callsAfter count the calls through the tap for the
		// step's job run when the paused process resumed and after it had
		// settle to act on its late reply.
		callsAtResume int
		callsAfter    int
	}
	// stallMidCall queues a step with engine-1 alone, SIGSTOPs engine-1 while
	// the step's call is in flight, waits until engine-2 has moved the
	// pipeline to a resting state (stable) and the lease has passed, and
	// resumes engine-1.
	stallMidCall := func(ref string, queue func() string, stable func(PipelineRunState) bool) (string, stall) {
		resume := m.pauseEngine2(t)
		m.s.Endpoint.Hold()
		runID := queue()
		st := m.waitStepCall(ctx, t, runID, ref)
		// engine-2 runs again before engine-1 is paused, so a lock engine-2 holds
		// cannot be taken for engine-1's.
		resume()
		require.NoError(t, m.s.PauseOutsideReaperCycle(ctx, m.w1))
		pausedAt := time.Now()
		inFlight := m.tap.InFlight(st.JobRunID)
		// The answer now goes to a stopped process, which reads it on resume.
		m.s.Endpoint.Release()
		wctx, wcancel := context.WithTimeout(ctx, takeoverWait())
		before, err := m.s.WaitPipeline(wctx, runID, stable)
		wcancel()
		require.NoError(t, waitUntil(ctx, pausedAt.Add(staleThreshold+time.Second)))
		got := stall{step: ref, jobRunID: st.JobRunID, before: before, tookOver: err == nil, inFlightAtPause: inFlight}
		got.paused = time.Since(pausedAt)
		got.callsAtResume = len(m.tap.CallsFor(st.JobRunID))
		// Read while engine-1 is still paused: what it holds is the evidence.
		var diag string
		if err != nil {
			diag = m.s.DescribeDatabase(ctx, st.JobRunID)
		}
		require.NoError(t, m.w1.Resume())
		if err != nil {
			t.Errorf("DUR-033 finding: step %s was not taken over while engine-1 was paused for %s: %v\n%s", ref, got.paused, err, diag)
			return runID, got
		}
		require.NoError(t, sleepCtx(ctx, settle))
		after, ok, err := m.s.PipelineRun(ctx, runID)
		require.NoError(t, err)
		require.True(t, ok)
		got.after = after
		got.callsAfter = len(m.tap.CallsFor(st.JobRunID))
		return runID, got
	}

	parked := func(p PipelineRunState) bool { return approvalPending(p.Steps[StepApprove]) }
	stalls := make([]stall, 0, 2*rounds)
	accepted := make(map[string]string, rounds)
	for i := range rounds {
		key := fmt.Sprintf("dur033-%d", i)
		runID, st := stallMidCall(StepPrepare, m.trigger(ctx, t, key), parked)
		accepted[key] = runID
		stalls = append(stalls, st)
		_, st = stallMidCall(StepFinish, m.approval(ctx, t, runID), pipelineIs(domain.WfStatusCompleted))
		stalls = append(stalls, st)
	}
	rep, err := m.s.WaitPipelinesFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	for _, st := range stalls {
		t.Logf("stall of %s: paused=%s took_over=%t", st.step, st.paused.Round(time.Millisecond), st.tookOver)
	}
	t.Logf("report: %s", rep)

	t.Run("DUR-350 every pause lands while the step's call is unanswered, so the takeover calls again", func(t *testing.T) {
		for _, st := range stalls {
			assert.True(t, st.inFlightAtPause, "step %s: the call was answered before engine-1 stopped", st.step)
			assert.GreaterOrEqual(t, st.callsAtResume, 2, "step %s job run %s: no other process made the call again", st.step, st.jobRunID)
		}
	})

	t.Run("DUR-033 a paused engine process's late reply changes no pipeline history and repeats no effect", func(t *testing.T) {
		effects := m.s.Endpoint.Effects()
		for _, st := range stalls {
			require.True(t, st.tookOver, "step %s was not taken over while engine-1 was paused", st.step)
			assert.Greater(t, st.paused, staleThreshold, "step %s: the pause did not pass the lease", st.step)
			assert.Empty(t, cmp.Diff(st.before, st.after), "step %s: the late reply changed the pipeline history", st.step)
			assert.Equal(t, 1, effects[st.jobRunID], "step %s job run %s: effects at the endpoint", st.step, st.jobRunID)
			// The endpoint dedupes, so effects cannot repeat; the late reply
			// repeats work only if it makes the step dispatch again.
			assert.Equal(t, st.callsAtResume, st.callsAfter, "step %s job run %s: calls made after the paused process resumed", st.step, st.jobRunID)
		}
		assert.Equal(t, rounds, rep.ByStatus[domain.WfStatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestDUR034PipelineGracefulDrain sends SIGTERM to each engine process in
// turn while a pipeline load runs, with the default 15 s drain grace, and
// checks that every drain exits inside the grace and no pipeline work is
// lost.
func TestDUR034PipelineGracefulDrain(t *testing.T) {
	const (
		drains = 6
		grace  = 15 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Minute)
	defer cancel()
	m := startPipelineMatrix(ctx, t, Config{
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 2 * time.Second},
		Env:      map[string]string{"WORKER_DRAIN_TIMEOUT": grace.String()},
	})
	approver := m.s.StartApprover(ctx, 0)
	load := m.s.StartPipelineLoad(ctx, PipelineLoadConfig{PipelineID: m.pipe.ID, Rate: 2})

	type drain struct {
		worker   string
		inFlight int
		took     time.Duration
		err      error
	}
	done := make([]drain, 0, drains)
	workers := []*Process{m.w1, m.w2}
	for i := range drains {
		require.NoError(t, sleepCtx(ctx, 3*time.Second))
		w := workers[i%len(workers)]
		d := drain{worker: w.Name(), inFlight: m.tap.InFlightCount()}
		start := time.Now()
		// The harness waits past the grace so a drain that overruns it is
		// measured, not cut short.
		tctx, tcancel := context.WithTimeout(ctx, 2*grace)
		d.err = w.Terminate(tctx)
		tcancel()
		d.took = time.Since(start)
		done = append(done, d)
		require.NoError(t, w.Start(ctx))
	}
	accepted, failed := load.Stop()
	rep, err := m.s.WaitPipelinesFinished(ctx, accepted, recoveryBound)
	approved, calls := approver.Stop()
	require.NoError(t, err)
	handedBack := 0
	pipes, err := m.s.PipelineRuns(ctx)
	require.NoError(t, err)
	for _, p := range pipes {
		for _, st := range p.Steps {
			if st.JobRunAttempt > 1 {
				handedBack++
			}
		}
	}
	for _, d := range done {
		t.Logf("drain of %s: calls in flight=%d took=%s err=%v", d.worker, d.inFlight, d.took.Round(time.Millisecond), d.err)
	}
	t.Logf("step job runs replayed after a drain: %d; approver: approved=%d calls=%d", handedBack, approved, calls)
	t.Logf("report: %s", rep)
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d pipeline trigger keys never got a run ID: %v", len(failed), failed)
	}

	t.Run("DUR-034 a graceful drain during a pipeline finishes or hands back its work and loses nothing", func(t *testing.T) {
		withCalls := 0
		for _, d := range done {
			assert.NoError(t, d.err, "drain of %s did not exit gracefully", d.worker) //nolint:testifylint // every drain is checked, so one failure must not hide the rest
			assert.Less(t, d.took, grace+5*time.Second, "drain of %s overran the grace", d.worker)
			if d.inFlight > 0 {
				withCalls++
			}
		}
		assert.Positive(t, withCalls, "no drain landed while a call was in flight")
		require.Positive(t, rep.Accepted, "the load triggered no pipeline run")
		assert.Equal(t, rep.Created, rep.ByStatus[domain.WfStatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// TestDUR030PipelineKilledBeforeResultSaved kills the engine process after a
// pipeline step's endpoint answered and before the step's result is written.
func TestDUR030PipelineKilledBeforeResultSaved(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	m := startPipelineMatrix(ctx, t, Config{Endpoint: EndpointConfig{Dedupe: true}})

	resume := m.pauseEngine2(t)
	m.armEngine1(ctx, t, crashpoint.WorkerAfterDispatch)
	runID := m.trigger(ctx, t, "dur030")()
	wctx, wcancel := context.WithTimeout(ctx, time.Minute)
	defer wcancel()
	require.NoError(t, waitExit(wctx, m.w1))
	require.True(t, m.w1.SelfKilled(), "engine-1 exited without its kill point")
	killAt := time.Now()
	resume()
	k := m.observeTakeover(ctx, t, runID, StepPrepare, killAt)
	ensureRunning(ctx, t, m.w1)
	m.approval(ctx, t, runID)()
	rep, err := m.s.WaitPipelinesFinished(ctx, map[string]string{"dur030": runID}, recoveryBound)
	require.NoError(t, err)

	t.Run("DUR-030 the step's call is repeated with the same key, with one effect and one saved result", func(t *testing.T) {
		calls := m.tap.CallsFor(k.JobRunID)
		require.GreaterOrEqual(t, len(calls), 2, "the next owner did not make the call again")
		keys := idempotencyKeys(calls)
		require.Len(t, keys, 1, "calls carried different keys")
		assert.NotEmpty(t, keys[0])
		assert.Equal(t, 1, m.s.Endpoint.Effects()[k.JobRunID], "effects at the endpoint")
		assert.Equal(t, 1, succeededAttempts(ctx, t, m.s, k.JobRunID), "attempts saved as succeeded")
		assert.Equal(t, 1, rep.ByStatus[domain.WfStatusCompleted], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
	})
}
