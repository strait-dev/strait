//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// TestAllEngineProcessesKilled kills every strait process at once, several
// times, while runs are queued and in flight, and checks that each unfinished
// run resumes after the restart.
func TestAllEngineProcessesKilled(t *testing.T) {
	const rounds = 3
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()

	s := Start(t, Config{
		// The endpoint is slow so a backlog builds and calls are in flight
		// when every process dies.
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 400 * time.Millisecond},
		Env: map[string]string{
			"WORKER_CONCURRENCY": "4", "ADAPTIVE_CONCURRENCY_MIN": "4", "ADAPTIVE_CONCURRENCY_MAX": "4",
		},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "all-killed"})
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 40})
	unfinishedAtKill := make([]int, 0, rounds)
	for range rounds {
		time.Sleep(2 * time.Second)
		runs, err := s.Runs(ctx)
		require.NoError(t, err)
		open := 0
		for _, r := range runs {
			if !r.Status.IsFinal() {
				open++
			}
		}
		unfinishedAtKill = append(unfinishedAtKill, open)
		require.NoError(t, KillAll(ctx, s.Processes()))
	}
	accepted, failed := load.Stop()
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d trigger keys never got a run ID: %v", len(failed), failed)
	}

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	t.Logf("unfinished runs at each kill: %v", unfinishedAtKill)
	t.Logf("runs: %s", rep)

	t.Run("DUR-052 every unfinished run resumes after all engine processes are killed", func(t *testing.T) {
		for i, n := range unfinishedAtKill {
			require.Positive(t, n, "round %d killed the processes with no unfinished run", i+1)
		}
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Equal(t, rep.Created, rep.Finished, rep.String())
	})
}

// TestScheduleMissedDuringOutage kills every scheduler across several fire times
// of an every-minute schedule and checks that the restart starts one run for the
// latest of them and then fires normally.
func TestScheduleMissedDuringOutage(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Minute)
	defer cancel()

	s := Start(t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	workers := []*Process{s.Process("engine-1"), s.Process("engine-2")}

	// Create the schedule early in a minute, so the workers die before its
	// first fire time.
	created := time.Now().Truncate(time.Minute).Add(time.Minute)
	time.Sleep(time.Until(created) + 2*time.Second)
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "cron-outage"})
	require.NoError(t, err)
	_, err = s.CreateSchedule(ctx, jobID, "* * * * *", "")
	require.NoError(t, err)
	for _, worker := range workers {
		require.NoError(t, worker.Kill())
	}

	// Two fire times pass. Restart well after the second one, so its run counts
	// as a catch-up and the third is still ahead.
	latestMissed := created.Add(2 * time.Minute)
	time.Sleep(time.Until(latestMissed) + 25*time.Second)
	for _, worker := range workers {
		require.NoError(t, worker.Start(ctx))
	}

	type scheduled struct{ scheduledAt, catchUp string }
	scheduledRuns := func() []scheduled {
		rows, err := s.DB.Query(ctx, `
			SELECT COALESCE(metadata->>'_scheduled_at', ''), COALESCE(metadata->>'_catch_up', '')
			FROM runs WHERE project_id = $1 AND definition_id = $2
			ORDER BY created_at, id`, s.ProjectID(), jobID)
		require.NoError(t, err)
		defer rows.Close()
		var out []scheduled
		for rows.Next() {
			var r scheduled
			require.NoError(t, rows.Scan(&r.scheduledAt, &r.catchUp))
			out = append(out, r)
		}
		require.NoError(t, rows.Err())
		return out
	}

	// Both workers have loaded the schedule well before the next fire time.
	time.Sleep(10 * time.Second)
	afterRestart := scheduledRuns()
	time.Sleep(time.Until(latestMissed.Add(time.Minute)) + 10*time.Second)
	afterNextFire := scheduledRuns()

	_, err = s.DB.Exec(ctx, `DELETE FROM schedules WHERE target_id = $1`, jobID)
	require.NoError(t, err)

	t.Run("DUR-058 one run stands for the latest missed time, then the schedule goes on", func(t *testing.T) {
		missed := scheduled{scheduledAt: latestMissed.UTC().Format(time.RFC3339), catchUp: "true"}
		assert.Equal(t, []scheduled{missed}, afterRestart)
		assert.Equal(t, []scheduled{
			missed,
			{scheduledAt: latestMissed.Add(time.Minute).UTC().Format(time.RFC3339)},
		}, afterNextFire)
	})
}

// claims reads when each attempt of the project began, in order.
func claims(ctx context.Context, t *testing.T, s *Stack) []time.Time {
	t.Helper()
	rows, err := s.DB.Query(ctx, `
		SELECT started_at FROM run_attempts WHERE project_id = $1 AND started_at IS NOT NULL ORDER BY started_at`, s.ProjectID())
	require.NoError(t, err)
	at, err := pgx.CollectRows(rows, pgx.RowTo[time.Time])
	require.NoError(t, err)
	return at
}

// longestGap is the longest time between two claims that touches the window.
func longestGap(at []time.Time, from, to time.Time) time.Duration {
	var longest time.Duration
	for i := 1; i < len(at); i++ {
		if at[i].After(from) && at[i-1].Before(to) {
			longest = max(longest, at[i].Sub(at[i-1]))
		}
	}
	return longest
}

// claimGapBound is how long a fleet that loses or gains one engine may go without a
// claim: the other engines poll on their own, so it is far under the failover target.
const claimGapBound = 5 * time.Second

// TestDUR051_OneOfThreeEnginesKilled kills the engine that leads the outbox relay, with
// calls in flight, and leaves it dead: the other two finish its runs and one of them
// leads.
func TestDUR051_OneOfThreeEnginesKilled(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s, engines, owners := startThreeEngines(ctx, t, Config{
		// About 13 calls are in flight on each engine, so the kill always cuts some.
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 2 * time.Second},
		Env:      map[string]string{"ADAPTIVE_CONCURRENCY_MIN": "32"},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "one-of-three"})
	require.NoError(t, err)
	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 40})
	require.NoError(t, sleepCtx(ctx, 8*time.Second))

	wctx, done := context.WithTimeout(ctx, failoverBound)
	defer done()
	leader, err := owners.WaitHolder(wctx, singletonLock("outbox_relay"), nil)
	require.NoError(t, err)
	fence, err := s.RelayFence(ctx)
	require.NoError(t, err)
	killed := time.Now()
	require.NoError(t, leader.Process.Kill())
	next, err := owners.WaitHolder(wctx, singletonLock("outbox_relay"), func(p *Process) bool { return p != leader.Process })
	require.NoError(t, err)
	relayTook := time.Since(killed)
	require.NoError(t, sleepCtx(ctx, 10*time.Second))
	accepted, failed := load.Stop()
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	gap := longestGap(claims(ctx, t, s), killed, killed.Add(10*time.Second))
	fenceAfter, err := s.RelayFence(ctx)
	require.NoError(t, err)
	t.Logf("%s killed and not restarted; %s leads the relay %s later; longest time without a claim %s",
		leader.Process.Name(), next.Process.Name(), relayTook.Round(time.Millisecond), gap.Round(time.Millisecond))
	t.Logf("runs: %s", rep)

	t.Run("DUR-051 the other two engines finish every run", func(t *testing.T) {
		assert.Empty(t, failed)
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Greater(t, rep.MaxAttempt, 1, "the killed engine had no run in flight")
	})
	t.Run("DUR-051 claims go on while one engine is dead", func(t *testing.T) {
		assert.Less(t, gap, claimGapBound)
	})
	t.Run("DUR-051 one leader takes over, and no second one starts", func(t *testing.T) {
		assert.Equal(t, fence+1, fenceAfter, "each relay that starts to lead raises the fence")
		leading := 0
		for _, p := range engines {
			if p.Running() {
				v, err := s.Metric(ctx, p, "strait_cron_leader")
				require.NoError(t, err)
				leading += int(v)
			}
		}
		assert.Equal(t, 1, leading, "schedule leaders among the engines")
		checkBar(t, "DUR-051", relayTook, failoverBound, "the relay had no leader for")
	})
}

// TestDUR053_RollingReplaceOfEveryEngine stops each of three engines as a deploy does,
// and starts it again before the next, under load and with sleeps that end all along.
func TestDUR053_RollingReplaceOfEveryEngine(t *testing.T) {
	const (
		napSeconds = 5
		// napLateness is how late a sleep may end while its leader is replaced.
		napLateness = 10 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s, engines, _ := startThreeEngines(ctx, t, Config{
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 400 * time.Millisecond},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "rolling"})
	require.NoError(t, err)
	napID := shapePipeline(ctx, t, s, "nap", []map[string]any{
		{"step_ref": "nap", "step_type": string(domain.PipelineStepTypeSleep), "sleep_duration_secs": napSeconds},
	})
	cronIDs := createCronJobs(ctx, t, s, "rolling-cron", 3)
	due := nextMinute(5 * time.Second)

	// The replace runs across the fire time.
	require.NoError(t, waitUntil(ctx, due.Add(-20*time.Second)))
	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 40})
	naps := s.StartPipelineLoad(ctx, PipelineLoadConfig{PipelineID: napID, Rate: 4})
	require.NoError(t, sleepCtx(ctx, 5*time.Second))
	started := time.Now()
	for _, engine := range engines {
		tctx, done := context.WithTimeout(ctx, time.Minute)
		require.NoError(t, engine.Terminate(tctx), engine.Name())
		done()
		require.NoError(t, sleepCtx(ctx, 2*time.Second))
		require.NoError(t, engine.Start(ctx))
		require.NoError(t, sleepCtx(ctx, 3*time.Second))
	}
	replaced := time.Now()
	require.NoError(t, waitUntil(ctx, due.Add(5*time.Second)))
	accepted, failed := load.Stop()
	napping, failedNaps := naps.Stop()
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	gap := longestGap(claims(ctx, t, s), started, replaced)

	for _, id := range napping {
		run, err := s.WaitPipeline(ctx, id, func(r PipelineRunState) bool { return r.Status.IsTerminal() })
		require.NoError(t, err)
		require.Equal(t, domain.WfStatusCompleted, run.Status, id)
	}
	rows, err := s.DB.Query(ctx, `
		SELECT EXTRACT(EPOCH FROM finished_at - started_at)::float8 FROM pipeline_step_runs
		WHERE step_ref = 'nap' AND finished_at IS NOT NULL`)
	require.NoError(t, err)
	slept, err := pgx.CollectRows(rows, pgx.RowTo[float64])
	require.NoError(t, err)
	late := make([]time.Duration, 0, len(slept))
	for _, seconds := range slept {
		late = append(late, time.Duration((seconds-napSeconds)*float64(time.Second)))
	}
	t.Logf("three engines replaced in %s; longest time without a claim %s", replaced.Sub(started).Round(time.Second), gap.Round(time.Millisecond))
	t.Logf("%d sleeps of %d s ended late by p50=%s p99=%s max=%s", len(late), napSeconds,
		Percentile(late, 50).Round(time.Millisecond), Percentile(late, 99).Round(time.Millisecond), Percentile(late, 100).Round(time.Millisecond))
	t.Logf("runs: %s", rep)

	t.Run("DUR-053 a rolling replace loses no run and repeats none", func(t *testing.T) {
		assert.Empty(t, failed)
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Empty(t, rep.RepeatedCallKeys, "a stopped engine finishes its calls, so no run is called twice")
		assert.Less(t, gap, claimGapBound)
	})
	t.Run("DUR-053 timers fire through the replace", func(t *testing.T) {
		assert.Empty(t, failedNaps)
		assert.Len(t, late, len(napping), "every sleep ended once")
		assert.Less(t, Percentile(late, 100), napLateness)
		runs, _, lag := firesAt(ctx, t, s, cronIDs, due)
		assert.Equal(t, once(cronIDs), runs, "the schedules fired once at %s", due)
		assert.Less(t, lag, failoverBound)
	})
}

// TestDUR055_EngineAddedUnderLoad adds a third engine to two that are short of capacity.
func TestDUR055_EngineAddedUnderLoad(t *testing.T) {
	const sharesWithin = 10 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s, engines, _ := startThreeEngines(ctx, t, Config{
		// Two engines run 40 calls a second at this latency, so a backlog builds.
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 400 * time.Millisecond},
		Env: map[string]string{
			"WORKER_CONCURRENCY": "4", "ADAPTIVE_CONCURRENCY_MIN": "4", "ADAPTIVE_CONCURRENCY_MAX": "4",
		},
	})
	added := engines[2]
	require.NoError(t, added.Kill())
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "scale-out"})
	require.NoError(t, err)
	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 45})
	require.NoError(t, sleepCtx(ctx, 8*time.Second))

	dispatched := func(p *Process) float64 {
		n, err := s.Metric(ctx, p, "strait_dispatch_attempts_total")
		require.NoError(t, err)
		return n
	}
	starting := time.Now()
	require.NoError(t, added.Start(ctx))
	ready := time.Now()
	wctx, done := context.WithTimeout(ctx, sharesWithin)
	defer done()
	for dispatched(added) == 0 {
		require.NoError(t, sleepCtx(wctx, 50*time.Millisecond), "the new engine ran nothing")
	}
	firstRun := time.Since(ready)
	before := []float64{dispatched(engines[0]), dispatched(engines[1]), dispatched(added)}
	require.NoError(t, sleepCtx(ctx, 10*time.Second))
	share := make([]float64, len(engines))
	for i, p := range engines {
		share[i] = dispatched(p) - before[i]
	}
	accepted, failed := load.Stop()
	rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
	require.NoError(t, err)
	gap := longestGap(claims(ctx, t, s), starting, starting.Add(15*time.Second))
	t.Logf("engine-3 ready %s after its start and made its first call %s later; calls of each engine in the next 10 s: %v; longest time without a claim %s",
		ready.Sub(starting).Round(time.Millisecond), firstRun.Round(time.Millisecond), share, gap.Round(time.Millisecond))
	t.Logf("runs: %s", rep)

	t.Run("DUR-055 claims spread to the new engine without a gap", func(t *testing.T) {
		assert.Less(t, gap, claimGapBound)
		total := share[0] + share[1] + share[2]
		assert.Greater(t, share[2], total/6, "the new engine takes at least half of an even share")
	})
	t.Run("DUR-055 adding an engine runs no run twice", func(t *testing.T) {
		assert.Empty(t, failed)
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Empty(t, rep.RepeatedCallKeys)
		assert.Equal(t, 1, rep.MaxAttempt)
	})
}
