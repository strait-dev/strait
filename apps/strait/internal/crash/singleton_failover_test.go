//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/testutil/stack"
)

// threeEngineEnv keeps the four processes of a stack under the 100 connections of the
// shared Postgres container.
func threeEngineEnv(env map[string]string) map[string]string {
	all := map[string]string{"DB_MAX_CONNS": "16"}
	maps.Copy(all, env)
	return all
}

// startThreeEngines starts an API process and three engines, each engine behind a
// Postgres proxy of its own.
func startThreeEngines(ctx context.Context, t *testing.T, cfg Config) (*Stack, []*Process, *SessionOwners) {
	t.Helper()
	cfg.Processes, cfg.Env = ThreeEngines(), threeEngineEnv(cfg.Env)
	s := Start(t, cfg)
	engines := s.Processes()[1:]
	owners, err := s.ProxyEach(ctx, engines...)
	require.NoError(t, err)
	return s, engines, owners
}

// TestDUR056_HolderOfEachSingletonKilled kills the process that holds each singleton,
// one after the other, on three engines with the shipped intervals, and measures how
// long the loop goes without a holder. A slow singleton passes too rarely to be caught:
// after every kill its lock must be free for the next pass.
func TestDUR056_HolderOfEachSingletonKilled(t *testing.T) {
	// A pass of the loop is late when its process is: the bound is the time between
	// two asks of one process, and a busy machine adds to it.
	const lateness = 5 * time.Second
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	s, _, owners := startThreeEngines(ctx, t, Config{
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 200 * time.Millisecond},
		Env:      stack.ProductionLeaseEnv,
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "singletons"})
	require.NoError(t, err)
	load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 5})

	measured := make([]string, 0, len(scheduler.Singletons()))
	slow := make(map[string]int64)
	for _, singleton := range scheduler.Singletons() {
		if !singleton.FailsOverInTarget() {
			slow[singleton.Name] = singleton.LockID
		}
	}
	for _, singleton := range scheduler.Singletons() {
		if !singleton.FailsOverInTarget() {
			continue
		}
		t.Run("DUR-056 another process holds "+singleton.Name+" within its bound of a kill", func(t *testing.T) {
			wctx, done := context.WithTimeout(ctx, 2*scheduler.FailoverTarget)
			defer done()
			holder, err := owners.WaitHolder(wctx, singleton.LockID, nil)
			require.NoError(t, err)
			killed := time.Now()
			require.NoError(t, holder.Process.Kill())
			next, err := owners.WaitHolder(wctx, singleton.LockID, func(p *Process) bool { return p != holder.Process })
			require.NoError(t, err, s.DescribeDatabase(ctx))
			took := time.Since(killed)
			measured = append(measured, fmt.Sprintf("%s=%s", singleton.Name, took.Round(time.Millisecond)))
			t.Logf("%s: %s killed, %s holds it %s later (bound %s)",
				singleton.Name, holder.Process.Name(), next.Process.Name(), took.Round(time.Millisecond), singleton.Bound)

			checkBar(t, "DUR-056", took, scheduler.FailoverTarget, singleton.Name+" had no holder for")
			assert.Less(t, took, singleton.Bound+lateness, "%s went past the bound of its registry entry", singleton.Name)

			unseen := maps.Clone(slow)
			require.NoError(t, owners.waitFree(wctx, unseen), "locks of slow singletons that the kill left held: %v", unseen)
			require.NoError(t, holder.Process.Start(ctx))
		})
	}
	t.Logf("singleton failover after a kill, three engines: %s", strings.Join(measured, " "))

	accepted, failed := load.Stop()
	rep, err := s.WaitFinished(ctx, accepted, 12*time.Minute)
	require.NoError(t, err)
	t.Logf("runs: %s", rep)
	t.Run("DUR-056 no run is lost while every singleton changes its holder", func(t *testing.T) {
		assert.Empty(t, failed)
		assert.Empty(t, rep.Problems(), rep.String())
	})
}

// waitFree waits until each lock was seen free once, and drops it from locks.
func (o *SessionOwners) waitFree(ctx context.Context, locks map[string]int64) error {
	for {
		for name, lock := range locks {
			var held bool
			err := o.s.DB.QueryRow(ctx, `
				SELECT EXISTS (SELECT FROM pg_locks
				WHERE locktype = 'advisory' AND granted AND objsubid = 1
				  AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
				  AND (classid::bigint << 32) | objid::bigint = $1)`, lock).Scan(&held)
			if err != nil {
				return fmt.Errorf("look at lock %s: %w", name, err)
			}
			if !held {
				delete(locks, name)
			}
		}
		if len(locks) == 0 {
			return nil
		}
		if err := sleepCtx(ctx, lockPoll); err != nil {
			return err
		}
	}
}

// createCronJobs creates jobs with a schedule that fires at every minute, and returns the schedules.
func createCronJobs(ctx context.Context, t *testing.T, s *Stack, name string, jobs int) []string {
	t.Helper()
	ids := make([]string, jobs)
	for i := range ids {
		jobID, err := s.CreateJob(ctx, JobSpec{Name: fmt.Sprintf("%s-%d", name, i)})
		require.NoError(t, err)
		ids[i], err = s.CreateSchedule(ctx, jobID, "* * * * *", "")
		require.NoError(t, err)
	}
	return ids
}

// firesAt counts the runs and the fire keys each schedule made for one fire time, and
// how late the first run was.
func firesAt(ctx context.Context, t *testing.T, s *Stack, scheduleIDs []string, due time.Time) (runs, keys map[string]int, lag time.Duration) {
	t.Helper()
	runs, keys = make(map[string]int, len(scheduleIDs)), make(map[string]int, len(scheduleIDs))
	for _, id := range scheduleIDs {
		var made, claims int
		var late float64
		require.NoError(t, s.DB.QueryRow(ctx, `
			SELECT (SELECT count(*)::int FROM runs WHERE project_id = $1 AND idempotency_key = $2),
			       (SELECT count(*)::int FROM idempotency_keys WHERE project_id = $1 AND key = $2),
			       COALESCE((SELECT EXTRACT(EPOCH FROM min(created_at) - $3::timestamptz)::float8
			                 FROM runs WHERE project_id = $1 AND idempotency_key = $2), 0)`,
			s.ProjectID(), "schedule:"+id+":"+due.UTC().Format(time.RFC3339), due).Scan(&made, &claims, &late))
		if made > 0 {
			runs[id] = made
		}
		keys[id] = claims
		lag = max(lag, time.Duration(late*float64(time.Second)))
	}
	return runs, keys, lag
}

// waitFired waits until every schedule has a run for the fire time.
func waitFired(ctx context.Context, t *testing.T, s *Stack, scheduleIDs []string, due time.Time) {
	t.Helper()
	wctx, done := context.WithDeadline(ctx, due.Add(2*scheduler.FailoverTarget))
	defer done()
	for {
		runs, _, _ := firesAt(wctx, t, s, scheduleIDs, due)
		if len(runs) == len(scheduleIDs) {
			return
		}
		require.NoError(t, sleepCtx(wctx, pollInterval), "%d of %d schedules fired for %s", len(runs), len(scheduleIDs), due)
	}
}

// nextMinute is the first full minute at least lead from now.
func nextMinute(lead time.Duration) time.Time {
	return time.Now().Add(lead).Truncate(time.Minute).Add(time.Minute)
}

// once is what firesAt counts when every schedule fired once.
func once(scheduleIDs []string) map[string]int {
	want := make(map[string]int, len(scheduleIDs))
	for _, id := range scheduleIDs {
		want[id] = 1
	}
	return want
}

// TestDUR057_ScheduleFiresOnceAcrossAFailover kills the schedule leader of three engines
// around three fire times: just before, at, and just after it.
func TestDUR057_ScheduleFiresOnceAcrossAFailover(t *testing.T) {
	const jobs = 10
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s, _, owners := startThreeEngines(ctx, t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	scheduleIDs := createCronJobs(ctx, t, s, "failover", jobs)

	for _, offset := range []time.Duration{-50 * time.Millisecond, 0, 10 * time.Millisecond} {
		t.Run(fmt.Sprintf("DUR-057 TRIG-034 the schedule leader dies %s from the fire time", offset), func(t *testing.T) {
			due := nextMinute(5 * time.Second)
			require.NoError(t, waitUntil(ctx, due.Add(-time.Second)))
			wctx, done := context.WithTimeout(ctx, scheduler.FailoverTarget)
			defer done()
			leader, err := owners.WaitHolder(wctx, singletonLock("cron_leader"), nil)
			require.NoError(t, err)
			require.NoError(t, waitUntil(ctx, due.Add(offset)))
			killed := time.Now()
			require.NoError(t, leader.Process.Kill())
			next, err := owners.WaitHolder(wctx, singletonLock("cron_leader"), func(p *Process) bool { return p != leader.Process })
			require.NoError(t, err)
			took := time.Since(killed)

			waitFired(ctx, t, s, scheduleIDs, due)
			runs, keys, lag := firesAt(ctx, t, s, scheduleIDs, due)
			t.Logf("%s killed, %s leads %s later; %d schedules fired, the last %s after the time",
				leader.Process.Name(), next.Process.Name(), took.Round(time.Millisecond), len(runs), lag.Round(time.Millisecond))
			assert.Equal(t, once(scheduleIDs), runs, "runs of each schedule for %s", due)
			assert.Equal(t, once(scheduleIDs), keys, "fire keys of each schedule for %s", due)
			checkBar(t, "TRIG-034", took, scheduler.FailoverTarget, "the schedule had no leader for")
			checkBar(t, "DUR-057", lag, scheduler.FailoverTarget, "the last fire was late by")
			require.NoError(t, leader.Process.Start(ctx))
		})
	}
}

// TestTRIG035_TwoScheduleLeadersMakeOneRun puts two processes in the lead across a fire
// time: the server ends the leader's lock session, and the network does not tell the
// leader, which goes on until its ping times out.
func TestTRIG035_TwoScheduleLeadersMakeOneRun(t *testing.T) {
	const (
		jobs     = 40
		attempts = 4
		// splitBefore leaves the standby a second to take the lock, and is shorter than
		// the 5 s a ping takes to time out, so the old leader still leads at the fire time.
		splitBefore = 3 * time.Second
	)
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(10*time.Minute))
	defer cancel()
	s, _, owners := startThreeEngines(ctx, t, Config{Endpoint: EndpointConfig{Dedupe: true}})
	scheduleIDs := createCronJobs(ctx, t, s, "split", jobs)
	taken := func(p *Process) float64 {
		v, err := s.Metric(ctx, p, "strait_cron_batch_items_sum")
		require.NoError(t, err)
		return v
	}
	leads := func(p *Process) bool {
		v, err := s.Metric(ctx, p, "strait_cron_leader")
		require.NoError(t, err)
		return v == 1
	}

	// A leader asks for its lock again every 30 s. When that falls into the split it
	// stops leading there, so the split is made again at the next fire time.
	bothLed := func() bool {
		due := nextMinute(2 * splitBefore)
		require.NoError(t, waitUntil(ctx, due.Add(-splitBefore)))
		wctx, done := context.WithTimeout(ctx, scheduler.FailoverTarget)
		defer done()
		old, err := owners.WaitHolder(wctx, singletonLock("cron_leader"), nil)
		require.NoError(t, err)
		require.NoError(t, owners.SilenceSession(wctx, old))
		split := time.Now()
		next, err := owners.WaitHolder(wctx, singletonLock("cron_leader"), func(p *Process) bool { return p != old.Process })
		require.NoError(t, err)
		took := time.Since(split)
		oldTook, nextTook := taken(old.Process), taken(next.Process)

		require.NoError(t, waitUntil(ctx, due.Add(-50*time.Millisecond)))
		before := leads(old.Process) && leads(next.Process)
		require.NoError(t, waitUntil(ctx, due.Add(time.Second)))
		after := leads(old.Process) && leads(next.Process)
		waitFired(ctx, t, s, scheduleIDs, due)
		// The row lock lets one leader take a schedule and move it on, so the other does
		// not get as far as the key. Making the same time due again sends it there.
		tag, err := s.DB.Exec(ctx, `UPDATE schedules SET next_fire_at = $2 WHERE project_id = $1`, s.ProjectID(), due)
		require.NoError(t, err)
		require.EqualValues(t, jobs, tag.RowsAffected())
		bothAgain := leads(old.Process) && leads(next.Process)
		// The old leader has noticed by now, and whatever it had in flight is decided.
		live := store.DefaultLockSessionLiveness
		require.NoError(t, waitUntil(ctx, split.Add(live.LeaderNoticesWithin()+2*time.Second)))
		runs, keys, lag := firesAt(ctx, t, s, scheduleIDs, due)
		both := before && after && bothAgain
		t.Logf("%s and %s both led across %s: %t; %s took the lock %s after the split; the last fire was %s late",
			old.Process.Name(), next.Process.Name(), due.Format(time.TimeOnly), both, next.Process.Name(), took.Round(time.Millisecond), lag.Round(time.Millisecond))
		byOld, byNext := taken(old.Process)-oldTook, taken(next.Process)-nextTook
		t.Logf("schedules taken, twice for the same time: %s %.0f, %s %.0f", old.Process.Name(), byOld, next.Process.Name(), byNext)

		// However the split fell, the fire key holds.
		assert.Equal(t, once(scheduleIDs), runs, "runs of each schedule for %s", due)
		assert.Equal(t, once(scheduleIDs), keys, "fire keys of each schedule for %s", due)
		if !both {
			return false
		}
		t.Run("TRIG-035 two leaders make one run for each fire key", func(t *testing.T) {
			assert.Equal(t, once(scheduleIDs), runs)
			assert.InDelta(t, 2*jobs, byOld+byNext, 0, "every schedule was taken a second time and found its key claimed")
		})
		t.Run("TRIG-035 the leader whose session is gone stops by itself", func(t *testing.T) {
			holder, err := owners.WaitHolder(wctx, singletonLock("cron_leader"), nil)
			require.NoError(t, err)
			for _, p := range s.Processes()[1:] {
				assert.Equal(t, p == holder.Process, leads(p), "%s", p.Name())
			}
		})
		return true
	}
	for range attempts {
		if bothLed() {
			return
		}
	}
	require.FailNow(t, "no split had two leaders across the fire time")
}
