//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// parkedState is what the database shows of one running run and the runs parked
// behind it.
type parkedState struct {
	Running string
	// Waiting counts parked runs with no ready event on its way.
	Waiting int
	Slots   int
}

func readParkedState(ctx context.Context, t *testing.T, s *Stack, jobID, runID string) parkedState {
	t.Helper()
	var state parkedState
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT (SELECT state FROM runs WHERE id = $2),
		       (SELECT count(*) FROM run_parked WHERE definition_id = $1 AND released_at IS NULL),
		       (SELECT count(*) FROM run_slots WHERE definition_id = $1)`,
		jobID, runID).Scan(&state.Running, &state.Waiting, &state.Slots))
	return state
}

// TestJobKillBetweenSlotReleaseAndParkedSend stops the transaction that ends a
// run after it freed the slot and before it sent the next parked run. Holding the
// job's park lock stops it there. The worker is then killed before the
// transaction can commit, with or without its backend, or right after it commits.
// In every case the freed slot and the next run's event move together.
func TestJobKillBetweenSlotReleaseAndParkedSend(t *testing.T) {
	cases := []struct {
		name string
		// loseBackend ends the blocked backend, so its transaction rolls back.
		loseBackend bool
		// commitFirst lets the transaction commit before the worker dies.
		commitFirst bool
	}{
		{name: "DUR-062 RUNS-185 the worker dies while the release waits"},
		{name: "DUR-062 RUNS-185 the worker and its transaction are both lost", loseBackend: true},
		{name: "DUR-062 RUNS-185 the worker dies after the release commits", commitFirst: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
			defer cancel()

			s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
			gate := s.NewGate()
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "parked"}, JobOptions{
				EndpointURL: gate.URL(),
				Fields:      map[string]any{"max_concurrency": 1},
			})
			require.NoError(t, err)
			owner, survivor := s.Process("engine-1"), s.Process("engine-2")
			require.NoError(t, survivor.Pause())
			gate.Hold()

			accepted := make(map[string]string)
			trigger := func(key string) string {
				runID, err := s.TriggerRun(ctx, jobID, key)
				require.NoError(t, err)
				accepted[key] = runID
				return runID
			}
			first := trigger("parked-1")
			_, err = gate.WaitCalls(ctx, 1)
			require.NoError(t, err)
			trigger("parked-2")
			trigger("parked-3")
			require.Eventually(t, func() bool {
				return readParkedState(ctx, t, s, jobID, first).Waiting == 2
			}, 30*time.Second, 50*time.Millisecond, "the runs over the limit were not parked")

			holder, err := s.DB.Acquire(ctx)
			require.NoError(t, err)
			defer holder.Release()
			_, err = holder.Exec(ctx, `SELECT pg_advisory_lock(queue_park_lock_key($1))`, jobID)
			require.NoError(t, err)
			unlock := func() {
				_, err := holder.Exec(ctx, `SELECT pg_advisory_unlock(queue_park_lock_key($1))`, jobID)
				require.NoError(t, err)
			}

			gate.Release()
			var blocked []int32
			require.Eventually(t, func() bool {
				blocked = blockedOnAdvisoryLock(ctx, t, s)
				return len(blocked) > 0
			}, 30*time.Second, 20*time.Millisecond, "the completion did not reach the release")
			require.Equal(t, parkedState{Running: "running", Waiting: 2, Slots: 1},
				readParkedState(ctx, t, s, jobID, first), "nothing of the completion is visible yet")

			if !tc.commitFirst {
				require.NoError(t, owner.Kill())
			}
			// The endpoint holds every call from here on, so the worker cannot run the
			// released run to its end, releasing the next one, before it is killed.
			gate.Hold()
			if tc.loseBackend {
				for _, pid := range blocked {
					_, err := s.DB.Exec(ctx, `SELECT pg_terminate_backend($1)`, pid)
					require.NoError(t, err)
				}
				require.Eventually(t, func() bool {
					return len(blockedOnAdvisoryLock(ctx, t, s)) == 0
				}, 10*time.Second, 20*time.Millisecond, "the terminated backends did not leave")
			}
			unlock()
			if tc.commitFirst {
				require.Eventually(t, func() bool {
					return readParkedState(ctx, t, s, jobID, first).Running == "completed"
				}, 30*time.Second, 5*time.Millisecond, "the completion did not commit")
				require.NoError(t, owner.Kill())
			}
			require.Eventually(t, func() bool {
				return len(blockedOnAdvisoryLock(ctx, t, s)) == 0 && !transactionOpen(ctx, t, s, blocked)
			}, 30*time.Second, 20*time.Millisecond)

			after := readParkedState(ctx, t, s, jobID, first)
			t.Logf("after the kill: %+v", after)
			rolledBack := parkedState{Running: "running", Waiting: 2, Slots: 1}
			switch {
			case tc.loseBackend:
				assert.Equal(t, rolledBack, after)
			case tc.commitFirst:
				// The dead worker may have claimed the released run, but its call
				// was held, so the run did not finish and release the last one. The
				// slot is free or already taken again.
				assert.Equal(t, "completed", after.Running)
				assert.Equal(t, 1, after.Waiting, "one parked run was released")
			default:
				finished := parkedState{Running: "completed", Waiting: 1, Slots: 0}
				assert.Contains(t, []parkedState{finished, rolledBack}, after)
			}

			gate.Release()
			require.NoError(t, survivor.Resume())
			rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
			require.NoError(t, err)
			t.Logf("runs: %s", rep)
			assert.Equal(t, 3, rep.ByStatus[domain.RunStateCompleted], rep.String())
			assert.Empty(t, rep.Problems(), rep.String())
			for _, runID := range accepted {
				assert.Equal(t, 1, s.Endpoint.Effects()[runID], "effects of run %s", runID)
			}
			end := readParkedState(ctx, t, s, jobID, first)
			assert.Zero(t, end.Waiting, "runs left parked")
			assert.Zero(t, end.Slots, "slots held with no run running")
		})
	}
}

func blockedOnAdvisoryLock(ctx context.Context, t *testing.T, s *Stack) []int32 {
	t.Helper()
	rows, err := s.DB.Query(ctx, `
		SELECT pid FROM pg_stat_activity
		WHERE datname = current_database() AND wait_event_type = 'Lock' AND wait_event = 'advisory'`)
	require.NoError(t, err)
	defer rows.Close()
	var pids []int32
	for rows.Next() {
		var pid int32
		require.NoError(t, rows.Scan(&pid))
		pids = append(pids, pid)
	}
	require.NoError(t, rows.Err())
	return pids
}

// transactionOpen reports whether any of the backends still runs a transaction.
func transactionOpen(ctx context.Context, t *testing.T, s *Stack, pids []int32) bool {
	t.Helper()
	var open bool
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = ANY($1) AND xact_start IS NOT NULL)`,
		pids).Scan(&open))
	return open
}
