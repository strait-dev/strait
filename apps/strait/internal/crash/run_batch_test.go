//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/samber/lo"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/domain"
)

// batchKillRuns is how many runs each kill below has in flight, under one
// worker's concurrency.
const batchKillRuns = 20

// runIDsIn returns the project's runs in state.
func runIDsIn(ctx context.Context, t *testing.T, s *Stack, state domain.RunStateName) []string {
	t.Helper()
	rows, err := s.DB.Query(ctx, `SELECT id::text FROM runs WHERE project_id = $1 AND state = $2`, s.ProjectID(), state)
	require.NoError(t, err)
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		require.NoError(t, rows.Scan(&id))
		ids = append(ids, id)
	}
	require.NoError(t, rows.Err())
	return ids
}

// triggerBatch starts batchKillRuns runs and returns them keyed by idempotency key.
func triggerBatch(ctx context.Context, t *testing.T, s *Stack, jobID string) map[string]string {
	t.Helper()
	accepted := make(map[string]string, batchKillRuns)
	for i := range batchKillRuns {
		key := "batch-" + string(rune('a'+i))
		runID, err := s.TriggerRun(ctx, jobID, key)
		require.NoError(t, err)
		accepted[key] = runID
	}
	return accepted
}

// holdRunRow locks one run, so a statement that moves it waits inside Postgres.
//
//nolint:contextcheck,nolintlint // the release runs in cleanup, after ctx is cancelled
func holdRunRow(ctx context.Context, t *testing.T, s *Stack, runID string) (release func()) {
	t.Helper()
	tx, err := s.DB.Begin(ctx)
	require.NoError(t, err)
	_, err = tx.Exec(ctx, `SELECT 1 FROM runs WHERE id = $1 FOR UPDATE`, runID)
	require.NoError(t, err)
	release = func() { _ = tx.Rollback(context.Background()) }
	t.Cleanup(release)
	return release
}

// batchStatements counts the batch moves Postgres is running, waiting ones included.
func batchStatements(ctx context.Context, t *testing.T, s *Stack, waitingOnly bool) int {
	t.Helper()
	var n int
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT count(*) FROM pg_stat_activity
		WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'active'
		  AND query LIKE '%input AS (%FROM jsonb_to_recordset($1::jsonb)%'
		  AND (NOT $1 OR wait_event_type = 'Lock')`, waitingOnly).Scan(&n))
	return n
}

func waitForBatch(ctx context.Context, t *testing.T, s *Stack, waitingOnly bool, want func(int) bool) {
	t.Helper()
	require.Eventually(t, func() bool { return want(batchStatements(ctx, t, s, waitingOnly)) },
		30*time.Second, 20*time.Millisecond)
}

// TestKillMidCompletionBatch kills a worker while it writes a batch of finished
// runs: before the statement, while Postgres runs it, and after it committed
// with no caller answered.
func TestKillMidCompletionBatch(t *testing.T) {
	cases := []struct {
		name  string
		point crashpoint.Point
	}{
		{name: "before the statement", point: crashpoint.WorkerBeforeCompletionBatch},
		{name: "inside the statement"},
		{name: "after the commit and before the callers hear", point: crashpoint.WorkerAfterCompletionBatch},
	}
	for _, tc := range cases {
		t.Run("DUR-018 a kill "+tc.name+" loses no completion and repeats no delivery", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
			defer cancel()

			ownerEnv := map[string]string{"WORKER_COMPLETION_WINDOW": "5ms"}
			if tc.point != "" {
				ownerEnv[crashpoint.EnvVar] = string(tc.point)
			}
			s := Start(t, Config{Processes: jobKillProcesses(ownerEnv), Endpoint: EndpointConfig{Dedupe: true}})
			webhooks := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
			t.Cleanup(webhooks.Close)
			gate := s.NewGate()
			var subscriptionID string
			require.NoError(t, s.DB.QueryRow(ctx, `
				INSERT INTO webhook_subscriptions (project_id, webhook_url, event_types, secret)
				VALUES ($1, $2, ARRAY['run.completed'], 'whsec_crash') RETURNING id::text`,
				s.ProjectID(), webhooks.URL).Scan(&subscriptionID))
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "completion-batch"}, JobOptions{EndpointURL: gate.URL()})
			require.NoError(t, err)
			owner, survivor := s.Process("worker-1"), s.Process("worker-2")

			require.NoError(t, survivor.Pause())
			gate.Hold()
			accepted := triggerBatch(ctx, t, s, jobID)
			_, err = gate.WaitCalls(ctx, batchKillRuns)
			require.NoError(t, err)

			if tc.point != "" {
				gate.Release()
				wctx, wcancel := context.WithTimeout(ctx, time.Minute)
				defer wcancel()
				require.NoError(t, waitExit(wctx, owner))
				require.True(t, owner.SelfKilled(), "worker-1 exited without its kill point")
				require.Positive(t, owner.CrashpointHits()[tc.point], "kill point %s did not fire", tc.point)
			} else {
				release := holdRunRow(ctx, t, s, lo.Values(accepted)[0])
				gate.Release()
				waitForBatch(ctx, t, s, true, func(n int) bool { return n > 0 })
				require.NoError(t, owner.Kill())
				release()
				// Postgres finishes or abandons what the dead process sent.
				waitForBatch(ctx, t, s, false, func(n int) bool { return n == 0 })
			}

			committed := runIDsIn(ctx, t, s, domain.RunStateCompleted)
			if tc.point == crashpoint.WorkerAfterCompletionBatch {
				require.GreaterOrEqual(t, len(committed), 2, "the batch committed before the kill")
			}
			if tc.point == crashpoint.WorkerBeforeCompletionBatch {
				require.LessOrEqual(t, len(committed), batchKillRuns-2, "the batch had not committed at the kill")
			}
			require.NoError(t, survivor.Resume())

			rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
			require.NoError(t, err)
			t.Logf("%d runs committed at the kill; runs: %s", len(committed), rep)
			assert.Empty(t, rep.Problems(), rep.String())
			assert.Equal(t, batchKillRuns, rep.ByStatus[domain.RunStateCompleted], rep.String())

			calls := ByKey(gate.Calls())
			for _, runID := range committed {
				assert.Len(t, calls[runID], 1, "a run completed before the kill was called again")
			}
			// The relay writes subscription deliveries from the events the moves committed with.
			_, _, err = pollUntil(ctx, recoveryBound,
				func(ctx context.Context) (int, error) {
					var pending int
					err := s.DB.QueryRow(ctx, `
						SELECT count(*) FROM event_outbox
						WHERE project_id = $1 AND topic = 'run.state_changed' AND published_at IS NULL`,
						s.ProjectID()).Scan(&pending)
					return pending, err
				},
				func(pending int) bool { return pending == 0 })
			require.NoError(t, err)
			var runsDelivered, deliveries int
			require.NoError(t, s.DB.QueryRow(ctx,
				`SELECT count(DISTINCT run_id), count(*) FROM webhook_deliveries WHERE subscription_id = $1`,
				subscriptionID).Scan(&runsDelivered, &deliveries))
			assert.Equal(t, batchKillRuns, runsDelivered, "every completed run has its webhook delivery")
			assert.Equal(t, batchKillRuns, deliveries, "and only one")
		})
	}
}

// TestKillMidStaleBatch kills the reaping process around the statement that
// moves the runs a dead worker left behind. They move together or not at all.
func TestKillMidStaleBatch(t *testing.T) {
	cases := []struct {
		name  string
		point crashpoint.Point
		// queued is how many runs the kill leaves queued; -1 allows none or all.
		queued int
	}{
		{name: "before the statement", point: crashpoint.SchedulerBeforeStaleMoves, queued: 0},
		{name: "inside the statement", queued: -1},
		{name: "after the commit", point: crashpoint.SchedulerAfterStaleMoves, queued: batchKillRuns},
	}
	for _, tc := range cases {
		t.Run("RUNS-268 a reaper killed "+tc.name+" leaves no run half moved or lost", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
			defer cancel()

			processes := jobKillProcesses(nil)
			if tc.point != "" {
				processes[2].Env = map[string]string{crashpoint.EnvVar: string(tc.point)}
			}
			s := Start(t, Config{Processes: processes, Endpoint: EndpointConfig{Dedupe: true}})
			gate := s.NewGate()
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "stale-batch"}, JobOptions{EndpointURL: gate.URL()})
			require.NoError(t, err)
			holder, reaper := s.Process("worker-1"), s.Process("worker-2")

			require.NoError(t, s.PauseOutsideReaperCycle(ctx, reaper))
			gate.Hold()
			accepted := triggerBatch(ctx, t, s, jobID)
			_, err = gate.WaitCalls(ctx, batchKillRuns)
			require.NoError(t, err)
			require.NoError(t, holder.Kill())
			// Every run is stale before the reaper looks, so one pass takes them all.
			require.Eventually(t, func() bool {
				var stale int
				err := s.DB.QueryRow(ctx, `
					SELECT count(*) FROM run_attempts a JOIN runs r ON r.id = a.run_id
					WHERE r.project_id = $1 AND a.outcome IS NULL AND a.heartbeat_at < now() - interval '6 seconds'`,
					s.ProjectID()).Scan(&stale)
				return err == nil && stale == batchKillRuns
			}, time.Minute, 100*time.Millisecond)

			if tc.point != "" {
				require.NoError(t, reaper.Resume())
				wctx, wcancel := context.WithTimeout(ctx, time.Minute)
				defer wcancel()
				require.NoError(t, waitExit(wctx, reaper))
				require.Positive(t, reaper.CrashpointHits()[tc.point], "kill point %s did not fire", tc.point)
			} else {
				release := holdRunRow(ctx, t, s, lo.Values(accepted)[0])
				require.NoError(t, reaper.Resume())
				waitForBatch(ctx, t, s, true, func(n int) bool { return n > 0 })
				require.NoError(t, reaper.Kill())
				release()
				waitForBatch(ctx, t, s, false, func(n int) bool { return n == 0 })
			}

			queued := len(runIDsIn(ctx, t, s, domain.RunStateQueued))
			t.Logf("%d of %d runs queued at the kill", queued, batchKillRuns)
			if tc.queued >= 0 {
				assert.Equal(t, tc.queued, queued)
			} else {
				assert.Contains(t, []int{0, batchKillRuns}, queued, "a statement moves every run or none")
			}

			gate.Release()
			reaper.UnsetEnv(crashpoint.EnvVar)
			require.NoError(t, reaper.Start(ctx))
			require.NoError(t, holder.Start(ctx))
			rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
			require.NoError(t, err)
			assert.Empty(t, rep.Problems(), rep.String())
			assert.Equal(t, batchKillRuns, rep.ByStatus[domain.RunStateCompleted], rep.String())
		})
	}
}

// TestKillMidDeadLetterTrim kills the reaping process around the statements that
// move stale runs into a full dead-letter queue and make their room. No kill
// leaves the queue over its cap.
func TestKillMidDeadLetterTrim(t *testing.T) {
	const limit, stale = 3, 6
	cases := []struct {
		name  string
		point crashpoint.Point
	}{
		{name: "inside the trim"},
		{name: "after the commit", point: crashpoint.SchedulerAfterStaleMoves},
	}
	for _, tc := range cases {
		t.Run("RUNS-142 DUR-018 a reaper killed "+tc.name+" leaves the dead-letter queue within its cap", func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
			defer cancel()

			capEnv := map[string]string{"DLQ_MAX_PER_JOB": strconv.Itoa(limit)}
			processes := jobKillProcesses(capEnv)
			processes[2].Env = maps.Clone(capEnv)
			if tc.point != "" {
				processes[2].Env[crashpoint.EnvVar] = string(tc.point)
			}
			s := Start(t, Config{Processes: processes, Endpoint: EndpointConfig{Dedupe: true}})
			gate := s.NewGate()
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "dead-letter-trim", MaxAttempts: 1}, JobOptions{EndpointURL: gate.URL()})
			require.NoError(t, err)
			holder, reaper := s.Process("worker-1"), s.Process("worker-2")
			require.NoError(t, s.PauseOutsideReaperCycle(ctx, reaper))

			visible := func() (letters int) {
				require.NoError(t, s.DB.QueryRow(ctx,
					`SELECT count(*) FROM runs WHERE project_id = $1 AND state = 'dead_letter' AND visible_until IS NULL`,
					s.ProjectID()).Scan(&letters))
				return letters
			}
			trigger := func(prefix string, n int) {
				for i := range n {
					_, err := s.TriggerRun(ctx, jobID, prefix+strconv.Itoa(i))
					require.NoError(t, err)
				}
			}

			gate.Fail(true)
			trigger("full-", limit)
			require.Eventually(t, func() bool { return visible() == limit }, time.Minute, 100*time.Millisecond,
				"the queue is full before the runs that go stale")
			gate.Fail(false)

			gate.Hold()
			trigger("stale-", stale)
			_, err = gate.WaitCalls(ctx, limit+stale)
			require.NoError(t, err)
			require.NoError(t, holder.Kill())
			require.Eventually(t, func() bool {
				var silent int
				err := s.DB.QueryRow(ctx, `
					SELECT count(*) FROM run_attempts a JOIN runs r ON r.id = a.run_id
					WHERE r.project_id = $1 AND a.outcome IS NULL AND a.heartbeat_at < now() - interval '6 seconds'`,
					s.ProjectID()).Scan(&silent)
				return err == nil && silent == stale
			}, time.Minute, 100*time.Millisecond)

			if tc.point != "" {
				require.NoError(t, reaper.Resume())
				wctx, wcancel := context.WithTimeout(ctx, time.Minute)
				defer wcancel()
				require.NoError(t, waitExit(wctx, reaper))
				require.Positive(t, reaper.CrashpointHits()[tc.point], "kill point %s did not fire", tc.point)
			} else {
				// The trim locks the oldest letter, so holding it stops the reaper between
				// its move and its commit.
				tx, err := s.DB.Begin(ctx)
				require.NoError(t, err)
				t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
				_, err = tx.Exec(ctx, `SELECT 1 FROM runs WHERE project_id = $1 AND state = 'dead_letter'
					ORDER BY finished_at, id LIMIT 1 FOR UPDATE`, s.ProjectID())
				require.NoError(t, err)
				trimming := func(waitingOnly bool) (n int) {
					require.NoError(t, s.DB.QueryRow(ctx, `
						SELECT count(*) FROM pg_stat_activity
						WHERE datname = current_database() AND pid <> pg_backend_pid() AND state = 'active'
						  AND query LIKE '%WITH entrants AS (%' AND (NOT $1 OR wait_event_type = 'Lock')`,
						waitingOnly).Scan(&n))
					return n
				}
				require.NoError(t, reaper.Resume())
				require.Eventually(t, func() bool { return trimming(true) > 0 }, 30*time.Second, 20*time.Millisecond)
				require.Equal(t, limit, visible(), "nothing is committed while the trim waits")
				require.NoError(t, reaper.Kill())
				require.NoError(t, tx.Rollback(ctx))
				require.Eventually(t, func() bool { return trimming(false) == 0 }, 30*time.Second, 20*time.Millisecond)
			}

			dead := len(runIDsIn(ctx, t, s, domain.RunStateDeadLetter))
			t.Logf("%d dead letters at the kill, %d visible", dead, visible())
			assert.Equal(t, limit, visible())
			if tc.point != "" {
				assert.Equal(t, limit+stale, dead, "the stale runs moved before the kill")
			} else {
				assert.Contains(t, []int{limit, limit + stale}, dead, "the move and its trim commit together or not at all")
			}

			gate.Release()
			reaper.UnsetEnv(crashpoint.EnvVar)
			require.NoError(t, reaper.Start(ctx))
			require.Eventually(t, func() bool { return len(runIDsIn(ctx, t, s, domain.RunStateDeadLetter)) == limit+stale },
				recoveryBound, 200*time.Millisecond, "every stale run ends")
			assert.Equal(t, limit, visible())
		})
	}
}
