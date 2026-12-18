//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crashpoint"
	"strait/internal/dispatch"
	"strait/internal/domain"
)

// TestRunsHeldByAnOpenCircuitAndTheirStartWindow opens an endpoint's circuit with
// real failures, holds two runs behind it, one with the default start window of
// its job (the attempt timeout plus 60 s) and one with a start window of its own,
// ends the outage, and kills the worker that claims the probe.
//
// The default start window is shorter than two probe cycles (the circuit cools
// down for a minute, and a probe lost to a kill is not repeated before another
// minute has passed), so the run with the default window ends expired, as
// docs/architecture/run-lifecycle.md says a run that has not started does. The
// run with a window of its own survives the outage and the lost probe and
// completes once. This is why the job crash bars set a start window: a circuit
// that 5 failures in a row open must cost no run a bar counts.
func TestRunsHeldByAnOpenCircuitAndTheirStartWindow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(15*time.Minute))
	defer cancel()

	s := Start(t, Config{Processes: jobKillProcesses(nil), Endpoint: EndpointConfig{Dedupe: true}})
	endpoint := s.NewGate()
	ownWindow, err := s.CreateJobWith(ctx, JobSpec{Name: "gate-own-window"}, JobOptions{
		EndpointURL: endpoint.URL(), Fields: map[string]any{"run_ttl_secs": 3600},
	})
	require.NoError(t, err)
	defaultWindow, err := s.CreateJobWith(ctx, JobSpec{Name: "gate-default-window"}, JobOptions{EndpointURL: endpoint.URL()})
	require.NoError(t, err)
	key := dispatch.EndpointKey(s.ProjectID(), "", endpoint.URL())
	accepted := map[string]string{}

	// Failures in a row open the circuit the way an endpoint outage does.
	endpoint.Fail(true)
	for i := range 3 {
		name := "opener-" + string(rune('a'+i))
		runID, err := s.TriggerRun(ctx, ownWindow, name)
		require.NoError(t, err)
		accepted[name] = runID
	}
	require.Eventually(t, func() bool {
		var state string
		err := s.DB.QueryRow(ctx, `SELECT state FROM endpoint_circuit_state WHERE endpoint_url = $1`, key).Scan(&state)
		return err == nil && state == "open"
	}, 90*time.Second, 200*time.Millisecond, "the failures did not open the circuit")

	ownRun, err := s.TriggerRun(ctx, ownWindow, "own-window")
	require.NoError(t, err)
	defaultRun, err := s.TriggerRun(ctx, defaultWindow, "default-window")
	require.NoError(t, err)
	accepted["own-window"] = ownRun
	accepted["default-window"] = defaultRun
	require.Eventually(t, func() bool {
		var held int
		err := s.DB.QueryRow(ctx, `
			SELECT count(*) FROM run_parked WHERE run_id = ANY($1) AND gate IS NOT NULL AND released_at IS NULL`,
			[]string{ownRun, defaultRun}).Scan(&held)
		return err == nil && held == 2
	}, 60*time.Second, 100*time.Millisecond, "the circuit did not hold both runs")

	// The outage ends, and the circuit cools for longer than the default window.
	endpoint.Fail(false)
	_, err = s.DB.Exec(ctx, `
		UPDATE endpoint_circuit_state SET half_open_until = now() + interval '150 seconds' WHERE endpoint_url = $1`, key)
	require.NoError(t, err)

	t.Run("DISP-120 a held run ends expired at its default start window", func(t *testing.T) {
		status, err := s.WaitRunStatus(ctx, defaultRun, isTerminal)
		require.NoError(t, err)
		assert.Equal(t, domain.RunStateExpired, status)
		assert.Empty(t, endpoint.CallsFor(defaultRun), "the run was never called")
	})

	// The circuit is still cooling, so the first claim after this point is the probe. Both
	// workers die at their next claim: the probe is lost to a kill.
	workers := []*Process{s.Process("engine-1"), s.Process("engine-2")}
	for _, w := range workers {
		w.SetEnv(crashpoint.EnvVar, string(crashpoint.WorkerAfterClaim)+"=1")
		require.NoError(t, w.Restart(ctx))
	}
	killed := waitAnyExit(ctx, t, workers, recoveryBound+3*time.Minute)
	require.True(t, killed.SelfKilled(), "worker %s exited without its kill point", killed.Name())
	for _, w := range workers {
		w.UnsetEnv(crashpoint.EnvVar)
		require.NoError(t, w.Restart(ctx))
	}

	t.Run("DISP-120 a run with a start window of its own completes once after the outage and a lost probe", func(t *testing.T) {
		rep, err := s.WaitFinished(ctx, accepted, 6*time.Minute, AllowAnyTerminal())
		require.NoError(t, err)
		t.Logf("runs: %s", rep)
		assert.Equal(t, len(accepted)-1, rep.ByStatus[domain.RunStateCompleted], rep.String())
		assert.Equal(t, 1, rep.ByStatus[domain.RunStateExpired], rep.String())
		assert.Empty(t, rep.Problems(), rep.String())
		for name, runID := range accepted {
			if name != "default-window" {
				assert.Equal(t, 1, s.Endpoint.Effects()[runID], "run %s had %d effects", name, s.Endpoint.Effects()[runID])
			}
		}
		var held int
		require.NoError(t, s.DB.QueryRow(ctx, `SELECT count(*) FROM run_parked WHERE released_at IS NULL`).Scan(&held))
		assert.Zero(t, held, "runs still held behind a gate")
	})
}

// waitAnyExit returns the first of procs whose current incarnation exits.
func waitAnyExit(ctx context.Context, t *testing.T, procs []*Process, d time.Duration) *Process {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	exited := make(chan *Process, len(procs))
	for _, p := range procs {
		go func() {
			select {
			case <-p.Exited():
				exited <- p
			case <-ctx.Done():
			}
		}()
	}
	select {
	case p := <-exited:
		return p
	case <-ctx.Done():
		require.FailNow(t, "no process exited", "within %s", d)
		return nil
	}
}
