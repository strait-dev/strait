//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// defaultCrashSeed is the seed of the scheduled kill loops when STRAIT_CRASH_SEED
// is unset. A failing run is repeated with the seed its log names.
const defaultCrashSeed = 20261208

// scheduledWorkerPoints are the kill points armed in a worker one at a time:
// the points every run reaches, and the two retry points, which only the one
// call in ten that the endpoint fails reaches. At probability 1 a point fires at
// its first run, so the failure rate does not make the loop wait for it.
var scheduledWorkerPoints = []crashpoint.Point{
	crashpoint.WorkerAfterClaim,
	crashpoint.WorkerBeforeDispatch,
	crashpoint.WorkerAfterDispatch,
	crashpoint.WorkerBeforeComplete,
	crashpoint.WorkerAfterComplete,
	crashpoint.WorkerBeforeRetrySchedule,
	crashpoint.WorkerAfterRetrySchedule,
}

// scheduledPoints arms the API with the trigger transaction's point and each
// worker with every worker point.
func scheduledPoints() map[string][]crashpoint.Point {
	return map[string][]crashpoint.Point{
		"api":      {crashpoint.QueueBeforeEnqueueCommit},
		"worker-1": scheduledWorkerPoints,
		"worker-2": scheduledWorkerPoints,
	}
}

// scheduledSelfKills is how many self-kills at each point (at least) the schedule of a plan
// holds for the given number of kill point kills.
func scheduledSelfKills(s *Stack, points map[string][]crashpoint.Point, selfKills int) map[crashpoint.Point]int {
	names := make([]string, 0, len(s.Processes()))
	for _, p := range s.Processes() {
		names = append(names, p.Name())
	}
	out := map[crashpoint.Point]int{}
	for _, k := range killSchedule(names, points, 0, selfKills) {
		out[k.Point]++
	}
	return out
}

// barStartWindowSecs is the start deadline the jobs of the P3 crash bars set. Without one a run
// gets its job's attempt timeout plus 60 s, 90 s here, and a run waiting behind an endpoint gate
// outlives that: the test endpoint fails one call in ten, 5 failures in a row open the circuit,
// the circuit cools for a minute, and a probe lost to a kill is not repeated for another minute.
// The default window is shorter than two such cycles, so runs that were never started would end
// expired, which D18 does not count as finished. TestRunsHeldByAnOpenCircuitAndTheirStartWindow
// holds the behavior.
const barStartWindowSecs = 3600

// barStartWindow is the job option that sets the start deadline of a crash bar.
func barStartWindow() JobOptions {
	return JobOptions{Fields: map[string]any{"run_ttl_secs": barStartWindowSecs}}
}

// crashFinish is how a run may end in the P3 job crash bar (plan decision D18).
type crashFinish struct {
	ID            string
	State         domain.RunStateName
	FailureReason string
	Attempt       int
	MaxAttempts   int
	// Waited is how long the run lived from its creation to its end, and Error is the reason it
	// recorded, so a run that ended some other way shows what made it.
	Waited time.Duration
	Error  string
}

// unfinishedByD18 returns the runs of a project that did not finish the way D18
// asks: a run counts as finished only when it ends completed, or ends
// dead_letter with reason crash after kills spent its attempts. An expired run
// counts only after a start deadline the test set, and the bars set one of an hour.
func unfinishedByD18(ctx context.Context, s *Stack) ([]crashFinish, error) {
	rows, err := s.DB.Query(ctx, `
		SELECT r.id, r.state, COALESCE(r.failure_reason, ''), r.attempt, COALESCE(j.max_attempts, 0),
		       COALESCE(EXTRACT(EPOCH FROM (r.finished_at - r.created_at)), 0), COALESCE(r.error, '')
		FROM runs r
		LEFT JOIN jobs j ON j.id = r.definition_id
		WHERE r.project_id = $1
		  AND NOT (r.state = 'completed'
		        OR (r.state = 'dead_letter' AND r.failure_reason = 'crash' AND r.attempt >= COALESCE(j.max_attempts, 0)))
		ORDER BY r.created_at, r.id`, s.ProjectID())
	if err != nil {
		return nil, fmt.Errorf("read runs that D18 does not count as finished: %w", err)
	}
	defer rows.Close()
	var out []crashFinish
	for rows.Next() {
		var f crashFinish
		var state string
		var waited float64
		if err := rows.Scan(&f.ID, &state, &f.FailureReason, &f.Attempt, &f.MaxAttempts, &waited, &f.Error); err != nil {
			return nil, fmt.Errorf("scan run: %w", err)
		}
		f.State = domain.RunStateName(state)
		f.Waited = time.Duration(waited * float64(time.Second))
		out = append(out, f)
	}
	return out, rows.Err()
}

// watchUnstartedRuns logs, every few seconds, the runs that have waited longer than limit without
// starting, with which processes are up, so a stall of the run path shows when it began and how
// long it lasted. It returns a function that stops the watch.
func watchUnstartedRuns(ctx context.Context, t *testing.T, s *Stack, limit time.Duration) func() {
	t.Helper()
	wctx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		tick := time.NewTicker(5 * time.Second)
		defer tick.Stop()
		for {
			select {
			case <-wctx.Done():
				return
			case <-tick.C:
			}
			var waiting, noMarker, staleMarker, parked int
			var oldest float64
			err := s.DB.QueryRow(wctx, `
				SELECT count(*), COALESCE(max(EXTRACT(EPOCH FROM now() - r.created_at)), 0),
				       count(*) FILTER (WHERE emit.run_id IS NULL),
				       count(*) FILTER (WHERE emit.emitted_at < now() - interval '20 seconds'),
				       count(*) FILTER (WHERE EXISTS (SELECT 1 FROM run_parked p WHERE p.run_id = r.id AND p.released_at IS NULL))
				FROM runs r
				LEFT JOIN strait_pgque_ready_events emit ON emit.run_id = r.id AND emit.ready_generation = r.ready_generation
				WHERE r.project_id = $1 AND r.state IN ('queued', 'scheduled')
				  AND r.created_at < now() - make_interval(secs => $2)
				  AND (r.next_retry_at IS NULL OR r.next_retry_at <= now())`, s.ProjectID(), limit.Seconds()).
				Scan(&waiting, &oldest, &noMarker, &staleMarker, &parked)
			if err != nil || waiting == 0 {
				continue
			}
			var up []string
			for _, p := range s.Processes() {
				up = append(up, fmt.Sprintf("%s=%t", p.Name(), p.Running()))
			}
			var gated, jobStopped, slots, jobLimit int
			var circuit, health string
			_ = s.DB.QueryRow(wctx, `
				SELECT (SELECT count(*) FROM run_parked WHERE released_at IS NULL AND gate IS NOT NULL),
				       (SELECT count(*) FROM jobs WHERE project_id = $1 AND (NOT enabled OR paused)),
				       (SELECT count(*) FROM run_slots WHERE project_id = $1),
				       COALESCE((SELECT max(max_concurrency) FROM jobs WHERE project_id = $1), 0),
				       COALESCE((SELECT string_agg(state || '/' || consecutive_failures || '/' || COALESCE(half_open_until::text, '-'), ',') FROM endpoint_circuit_state), ''),
				       COALESCE((SELECT string_agg(round(health_score::numeric, 1)::text || '@' || updated_at::text, ',') FROM endpoint_health_scores), '')`, s.ProjectID()).
				Scan(&gated, &jobStopped, &slots, &jobLimit, &circuit, &health)
			t.Logf("stall detail: gated %d, jobs stopped %d, slots held %d, job max_concurrency %d, circuit [%s], health [%s]", gated, jobStopped, slots, jobLimit, circuit, health)
			t.Logf("stall %s: %d runs unstarted for over %s, oldest %.0fs (no ready marker %d, marker older than 20s %d, parked %d); processes %v",
				time.Now().UTC().Format("15:04:05"), waiting, limit, oldest, noMarker, staleMarker, parked, up)
		}
	}()
	return func() {
		cancel()
		<-done
	}
}

// callKeys groups the idempotency keys the calls of each run carried.
func callKeys(calls []Call) map[string][]string {
	byRun := map[string][]string{}
	for runID, runCalls := range ByKey(calls) {
		byRun[runID] = idempotencyKeys(runCalls)
	}
	return byRun
}

// TestP3BarJobKills is the job crash bar of P3: the P0 bar tightened by plan
// decision D18 and scheduled so that no kill point is left to chance. Hard kills
// of the API and the workers at every kill point on the run path, plus kills at
// random times, under a steady trigger load. The endpoint honors the key and
// fails one call in ten, so the retry path is in the mix.
func TestP3BarJobKills(t *testing.T) {
	kills := KillsFromEnv(t, defaultPullRequestKills)
	seed := SeedFromEnv(t, defaultCrashSeed)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(time.Duration(kills)*5*time.Second+15*time.Minute))
	defer cancel()

	s := Start(t, Config{
		Processes: DefaultProcesses(),
		Endpoint:  EndpointConfig{Dedupe: true, FailRate: 0.1, MaxLatency: 50 * time.Millisecond},
	})
	jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "p3-bar"}, barStartWindow())
	require.NoError(t, err)

	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
	stopWatch := watchUnstartedRuns(ctx, t, s, 20*time.Second)
	defer stopWatch()
	stats, killErr := RunScheduledKills(ctx, ScheduledKillPlan{
		Kills: kills, Targets: s.Processes(), Points: scheduledPoints(), Seed: seed,
	})
	accepted, failed := load.Stop()
	require.NoError(t, killErr, "seed %d: %s", seed, stats)

	rep, err := s.WaitFinished(ctx, accepted, recoveryBound, AllowAnyTerminal())
	require.NoError(t, err)
	t.Logf("seed %d kill loop: %s", seed, stats)
	t.Logf("runs: %s", rep)
	for _, p := range s.Processes() {
		t.Logf("process %s: %d starts, kill point hits %v", p.Name(), p.Starts(), p.CrashpointHits())
	}
	if len(failed) > 0 {
		t.Logf("DUR-079 finding: %d trigger keys never got a run ID: %v", len(failed), failed)
	}

	t.Run("DUR-001 the kill loop saw only the kills it caused and fired every point", func(t *testing.T) {
		assert.Equal(t, kills, stats.Total, stats.String())
		assert.Zero(t, stats.Unexpected, "processes exited without a kill: %s", stats)
		assert.Positive(t, stats.Harness, "no random kill happened: %s", stats)
		want := scheduledSelfKills(s, scheduledPoints(), stats.Crashpoint)
		require.NotEmpty(t, want)
		for point, n := range want {
			// A point armed in a process that a trigger reaches while it starts
			// can fire before the loop notices, so a point fires at least as
			// often as the schedule holds.
			assert.GreaterOrEqual(t, stats.ByPoint[point], n, "kill point %s fired %d times, the schedule holds %d: %s", point, stats.ByPoint[point], n, stats)
		}
	})

	t.Run("DUR-001 hard kills at random points lose no run", func(t *testing.T) {
		require.Positive(t, rep.Accepted, "the load triggered no run")
		assert.Empty(t, rep.Missing, "accepted runs with no row")
		assert.Equal(t, rep.Created, rep.Finished, rep.String())
		assert.Empty(t, rep.DuplicateTriggers, "trigger keys with more than one run")
		assert.Empty(t, rep.CompletedWithoutEffect, "completed runs with no effect at the endpoint")
		assert.Empty(t, rep.UnknownEffects, "effects for keys that match no run")
	})

	t.Run("DUR-001 D18 a run is completed, or dead_letter with reason crash after its attempts were spent", func(t *testing.T) {
		unfinished, err := unfinishedByD18(ctx, s)
		require.NoError(t, err)
		// A run ends expired only after a start deadline the test set. The job of this bar sets
		// one of an hour (barStartWindow), so an expired run here is a run that nothing started.
		assert.Empty(t, unfinished, "runs that D18 does not count as finished")
	})

	t.Run("DUR-002 no key had two effects while the endpoint honored the key", func(t *testing.T) {
		assert.Empty(t, rep.RepeatedEffects, "keys with more than one effect")
		effects := s.Endpoint.Effects()
		runs, err := s.Runs(ctx)
		require.NoError(t, err)
		require.NotEmpty(t, runs)
		for _, r := range runs {
			if r.Status == domain.RunStateCompleted {
				assert.Equal(t, 1, effects[r.ID], "run %s completed with %d effects", r.ID, effects[r.ID])
			} else {
				assert.LessOrEqual(t, effects[r.ID], 1, "run %s ended %s with %d effects", r.ID, r.Status, effects[r.ID])
			}
		}
	})

	t.Run("DUR-003 every call of a run carries one key and no two runs share one", func(t *testing.T) {
		byRun := callKeys(s.Endpoint.Calls())
		require.NotEmpty(t, byRun)
		all := make([]string, 0, len(byRun))
		repeated := 0
		for runID, keys := range byRun {
			require.Len(t, keys, 1, "run %s sent more than one idempotency key: %v", runID, keys)
			assert.NotEmpty(t, keys[0], "run %s sent no idempotency key", runID)
			all = append(all, keys[0])
			if len(ByKey(s.Endpoint.Calls())[runID]) > 1 {
				repeated++
			}
		}
		slices.Sort(all)
		assert.Len(t, slices.Compact(slices.Clone(all)), len(byRun), "runs shared an idempotency key")
		t.Logf("%d runs called the endpoint, %d of them more than once", len(byRun), repeated)
		assert.Positive(t, repeated, "no run was called again, so the repeat path was not tested")
	})

	t.Run("DUR-004 every run finishes after hard kills", func(t *testing.T) {
		assert.Empty(t, rep.NotFinished, rep.String())
		assert.Less(t, rep.RecoveryTime, recoveryBound, rep.String())
	})
}
