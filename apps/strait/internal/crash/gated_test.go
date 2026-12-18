//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/dispatch"
	"strait/internal/domain"
)

// gatedState is what the database shows of one run and its endpoint gate.
type gatedState struct {
	Run string
	// Gated counts runs held behind a gate with no ready event on its way.
	Gated int
	Slots int
}

func readGatedState(ctx context.Context, t *testing.T, s *Stack, jobID, runID string) gatedState {
	t.Helper()
	var state gatedState
	require.NoError(t, s.DB.QueryRow(ctx, `
		SELECT (SELECT state FROM runs WHERE id = $2),
		       (SELECT count(*) FROM run_parked WHERE definition_id = $1 AND gate IS NOT NULL AND released_at IS NULL),
		       (SELECT count(*) FROM run_slots WHERE definition_id = $1)`,
		jobID, runID).Scan(&state.Run, &state.Gated, &state.Slots))
	return state
}

// holdGateParks makes every insert of a gated run wait for an advisory lock the
// returned function releases, so a test can stop a park after it moved the run
// and before it commits.
func holdGateParks(ctx context.Context, t *testing.T, s *Stack) (release func()) {
	t.Helper()
	_, err := s.DB.Exec(ctx, `
		CREATE FUNCTION crash_hold_gate_park() RETURNS trigger LANGUAGE plpgsql
		AS $$ BEGIN PERFORM pg_advisory_xact_lock(hashtextextended('crash.gate-park', 0)); RETURN NEW; END $$;
		CREATE TRIGGER crash_hold_gate_park BEFORE INSERT ON run_parked
		FOR EACH ROW WHEN (NEW.gate IS NOT NULL) EXECUTE FUNCTION crash_hold_gate_park()`)
	require.NoError(t, err)
	return holdLock(ctx, t, s, `hashtextextended('crash.gate-park', 0)`)
}

// holdLock takes the advisory lock of the key expression and returns what
// releases it.
func holdLock(ctx context.Context, t *testing.T, s *Stack, key string, args ...any) (release func()) {
	t.Helper()
	conn, err := s.DB.Acquire(ctx)
	require.NoError(t, err)
	t.Cleanup(conn.Release)
	_, err = conn.Exec(ctx, `SELECT pg_advisory_lock(`+key+`)`, args...)
	require.NoError(t, err)
	return func() {
		_, err := conn.Exec(ctx, `SELECT pg_advisory_unlock(`+key+`)`, args...)
		require.NoError(t, err)
	}
}

// TestJobKillAroundGatePark kills the only working worker while it holds a run
// behind a closed endpoint gate, or releases it. In every case the run is either
// still claimed or recorded behind the gate, never lost, and another worker
// finishes it once the gate opens.
func TestJobKillAroundGatePark(t *testing.T) {
	const (
		duringPark = iota
		afterPark
		duringRelease
	)
	cases := []struct {
		name string
		at   int
	}{
		{name: "DUR-062 DISP-120 the worker dies while parking the refused run", at: duringPark},
		{name: "DUR-062 DISP-120 the worker dies after the park commits", at: afterPark},
		{name: "DUR-062 DISP-121 the worker dies while releasing the gate", at: duringRelease},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), testTimeout(5*time.Minute))
			defer cancel()

			s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
			endpoint := s.NewGate()
			jobID, err := s.CreateJobWith(ctx, JobSpec{Name: "gated"}, JobOptions{EndpointURL: endpoint.URL()})
			require.NoError(t, err)
			owner, survivor := s.Process("engine-1"), s.Process("engine-2")
			require.NoError(t, survivor.Pause())

			key := dispatch.EndpointKey(s.ProjectID(), "", endpoint.URL())
			_, err = s.DB.Exec(ctx, `
				INSERT INTO endpoint_circuit_state (endpoint_url, state, consecutive_failures, opened_at, half_open_until)
				VALUES ($1, 'open', 5, now(), now() + interval '1 hour')`, key)
			require.NoError(t, err)
			closeCircuit := func() {
				_, err := s.DB.Exec(ctx, `
					UPDATE endpoint_circuit_state
					SET state = 'closed', consecutive_failures = 0, half_open_until = NULL, updated_at = now()
					WHERE endpoint_url = $1`, key)
				require.NoError(t, err)
			}

			var releaseHold func()
			if tc.at == duringPark {
				releaseHold = holdGateParks(ctx, t, s)
			}
			runID, err := s.TriggerRun(ctx, jobID, "gated-1")
			require.NoError(t, err)
			accepted := map[string]string{"gated-1": runID}

			waitBlocked := func() {
				require.Eventually(t, func() bool {
					return len(blockedOnAdvisoryLock(ctx, t, s)) > 0
				}, 40*time.Second, 20*time.Millisecond, "nothing reached the held step")
			}
			waitGated := func() {
				require.Eventually(t, func() bool {
					return readGatedState(ctx, t, s, jobID, runID).Gated == 1
				}, 30*time.Second, 50*time.Millisecond, "the refused run was not gated")
			}
			killAndRelease := func() {
				blocked := blockedOnAdvisoryLock(ctx, t, s)
				require.NoError(t, owner.Kill())
				releaseHold()
				require.Eventually(t, func() bool {
					return len(blockedOnAdvisoryLock(ctx, t, s)) == 0 && !transactionOpen(ctx, t, s, blocked)
				}, 30*time.Second, 20*time.Millisecond)
			}

			switch tc.at {
			case duringPark:
				waitBlocked()
				require.Equal(t, gatedState{Run: "running", Slots: 1}, readGatedState(ctx, t, s, jobID, runID))
				killAndRelease()
				assert.Equal(t, gatedState{Run: "running", Slots: 1}, readGatedState(ctx, t, s, jobID, runID),
					"an uncommitted park leaves the claim as it was")
			case afterPark:
				waitGated()
				require.NoError(t, owner.Kill())
				assert.Equal(t, gatedState{Run: "queued", Gated: 1}, readGatedState(ctx, t, s, jobID, runID))
			case duringRelease:
				waitGated()
				releaseHold = holdLock(ctx, t, s, `queue_park_lock_key($1)`, jobID)
				closeCircuit()
				waitBlocked()
				killAndRelease()
				assert.Equal(t, gatedState{Run: "queued", Gated: 1}, readGatedState(ctx, t, s, jobID, runID),
					"an uncommitted release leaves the run behind its gate")
			}
			require.Empty(t, endpoint.Calls(), "no call was made through a closed gate")

			require.NoError(t, survivor.Resume())
			closeCircuit()
			rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
			require.NoError(t, err)
			t.Logf("runs: %s", rep)
			assert.Equal(t, 1, rep.ByStatus[domain.RunStateCompleted], rep.String())
			assert.Empty(t, rep.Problems(), rep.String())
			assert.Equal(t, 1, s.Endpoint.Effects()[runID])
			end := readGatedState(ctx, t, s, jobID, runID)
			assert.Zero(t, end.Gated)
			assert.Zero(t, end.Slots)
		})
	}
}
