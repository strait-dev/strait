//go:build crash

//nolint:paralleltest // crash tests each run a whole stack and kill its processes, one at a time
package crash

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestRollingDeploy proves Roll: it replaces every process once, never two at a time, and
// stops at the first one that cannot be replaced.
func TestRollingDeploy(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout(8*time.Minute))
	defer cancel()
	s := Start(t, Config{
		Processes: []ProcessSpec{
			{Name: "api-1", Mode: ModeAPI},
			{Name: "api-2", Mode: ModeAPI},
			{Name: "engine-1", Mode: ModeEngine},
			{Name: "engine-2", Mode: ModeEngine},
		},
		Env:      map[string]string{"WORKER_DRAIN_TIMEOUT": "20s"},
		Endpoint: EndpointConfig{Dedupe: true, MaxLatency: 200 * time.Millisecond},
	})
	jobID, err := s.CreateJob(ctx, JobSpec{Name: "rolled"})
	require.NoError(t, err)

	t.Run("DUR-441 every process is replaced once and the others stay up", func(t *testing.T) {
		load := s.StartLoad(ctx, LoadConfig{JobID: jobID, Rate: 20})
		var order []string
		// The check runs at the two moments the deploy moves on, so a process that is
		// down at either was stopped too early or is not back.
		allUp := func(_ context.Context, at *Process) error {
			for _, p := range s.Processes() {
				if !p.Running() {
					return fmt.Errorf("%s is down while the deploy is at %s", p.Name(), at.Name())
				}
			}
			return nil
		}
		replaced, err := s.Roll(ctx, RollConfig{
			Pause: 500 * time.Millisecond,
			BeforeStop: func(ctx context.Context, p *Process) error {
				order = append(order, p.Name())
				return allUp(ctx, p)
			},
			Replaced: allUp,
		}, s.Processes()...)
		require.NoError(t, err)
		accepted, failed := load.Stop()
		rep, err := s.WaitFinished(ctx, accepted, recoveryBound)
		require.NoError(t, err)

		assert.Equal(t, []string{"api-1", "api-2", "engine-1", "engine-2"}, order)
		require.Len(t, replaced, 4)
		for i, r := range replaced {
			t.Logf("%s: stopped in %s, away for %s", r.Process.Name(), r.Drained.Round(time.Millisecond), r.Away.Round(time.Millisecond))
			assert.Equal(t, order[i], r.Process.Name())
			assert.Equal(t, 2, r.Process.Starts())
			assert.Greater(t, r.Away, r.Drained)
		}
		t.Logf("runs: %s", rep)
		assert.Empty(t, failed)
		assert.Empty(t, rep.Problems(), rep.String())
		assert.Empty(t, rep.RepeatedCallKeys, "a stopped engine finishes its calls")
	})

	t.Run("DUR-441 a process that outlives its grace is killed and ends the deploy", func(t *testing.T) {
		gate := s.NewGate()
		heldJob, err := s.CreateJobWith(ctx, JobSpec{Name: "held", TimeoutSecs: 60}, JobOptions{EndpointURL: gate.URL()})
		require.NoError(t, err)
		gate.Hold()
		defer gate.Release()
		// One engine is left, so the held call is on it.
		first, second := s.Process("engine-1"), s.Process("engine-2")
		require.NoError(t, second.Kill())
		_, err = s.TriggerRun(ctx, heldJob, "held-1")
		require.NoError(t, err)
		_, err = gate.WaitCalls(ctx, 1)
		require.NoError(t, err)
		starts := second.Starts()

		replaced, err := s.Roll(ctx, RollConfig{Grace: time.Second}, first, second)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.ErrorContains(t, err, "engine-1")
		assert.Empty(t, replaced)
		assert.False(t, first.Running())
		assert.Equal(t, starts, second.Starts(), "the deploy went on after a failure")
	})

	t.Run("DUR-441 a process that does not start ends the deploy", func(t *testing.T) {
		first, second := s.Process("engine-1"), s.Process("engine-2")
		first.SetEnv("DATABASE_URL", "not a database url")
		starts := second.Starts()
		_, err := s.Roll(ctx, RollConfig{}, first, second)
		require.ErrorContains(t, err, "replace engine-1")
		assert.False(t, first.Running())
		assert.Equal(t, starts, second.Starts(), "the deploy went on after a failure")

		first.UnsetEnv("DATABASE_URL")
		replaced, err := s.Roll(ctx, RollConfig{}, first, second)
		require.NoError(t, err, "a later deploy starts what is down")
		assert.Len(t, replaced, 2)
		assert.True(t, first.Running())
		assert.True(t, second.Running())
	})
}
