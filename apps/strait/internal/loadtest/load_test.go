//go:build loadtest

package loadtest

import (
	"context"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/leonardomso/tick"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requirePanic(t *testing.T, err error, value string) {
	t.Helper()
	p, ok := errors.AsType[*tick.PanicError](err)
	require.True(t, ok, "the error is %v", err)
	assert.Equal(t, value, p.Value)
}

func TestRunLoad(t *testing.T) {
	t.Parallel()

	t.Run("the end of the context is no error and the work in flight is waited for", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithCancel(t.Context())
		var ended atomic.Bool
		err := runLoad(ctx, func(ctx context.Context, g *tick.Group) error {
			g.Go("trigger", task(func() {
				<-ctx.Done()
				time.Sleep(10 * time.Millisecond)
				ended.Store(true)
			}))
			cancel()
			return nil
		})

		require.NoError(t, err)
		assert.True(t, ended.Load())
	})

	t.Run("a goroutine that panics ends the load and is its error", func(t *testing.T) {
		t.Parallel()

		err := runLoad(t.Context(), func(ctx context.Context, g *tick.Group) error {
			g.Go("broken", task(func() { panic("broken load") }))
			<-ctx.Done()
			return nil
		})

		requirePanic(t, err, "broken load")
	})

	t.Run("an error of the load itself ends its goroutines", func(t *testing.T) {
		t.Parallel()

		broken := errors.New("no connection")
		err := runLoad(t.Context(), func(ctx context.Context, g *tick.Group) error {
			g.Go("worker", task(func() { <-ctx.Done() }))
			return broken
		})

		require.ErrorIs(t, err, broken)
	})
}

func TestRampReportsABrokenOperation_LOAD041(t *testing.T) {
	t.Parallel()

	for name, mode := range map[string]RampMode{"throughput": RampThroughput, "concurrency": RampConcurrency} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var calls atomic.Int64
			ramp := NewRampEngine(RampConfig{
				Mode: mode, StartRate: 100, StepSize: 1, StepInterval: time.Minute,
				StopCondition: StopCondition{MaxDuration: time.Minute},
			}, func(context.Context) error {
				if calls.Add(1) == 3 {
					panic("broken operation")
				}
				return nil
			})

			started := time.Now()
			_, err := ramp.Run(t.Context())

			requirePanic(t, err, "broken operation")
			assert.Less(t, time.Since(started), 30*time.Second, "the step ends with its first panic")
		})
	}
}

func TestRampAbortsAnOperationThatHangs_LOAD041(t *testing.T) {
	t.Parallel()

	ramp := NewRampEngine(RampConfig{
		Mode: RampThroughput, StartRate: 100, StepSize: 1, StepInterval: 50 * time.Millisecond,
		StopCondition: StopCondition{MaxDuration: time.Millisecond},
	}, func(ctx context.Context) error {
		<-ctx.Done()
		return ctx.Err()
	})

	result, err := ramp.Run(t.Context())

	require.NoError(t, err)
	assert.Positive(t, result.TotalErrors, "an aborted operation is an error")
}

func TestLoadsReportABrokenTrigger_LOAD041(t *testing.T) {
	t.Parallel()

	sim := NewTenantSimulator(TenantSimulatorConfig{
		Duration: time.Minute,
		Tenants:  []TenantProfile{{ID: "tenant-1", RunsPerMinute: 60000, HTTPPercent: 1}},
	}, func(context.Context, TenantProfile, string) error { panic("broken trigger") })

	_, err := sim.Run(t.Context())

	requirePanic(t, err, "broken trigger")
}

func TestTestServerClose(t *testing.T) {
	t.Parallel()

	t.Run("a server closes before its start, and twice after it", func(t *testing.T) {
		t.Parallel()

		require.NoError(t, NewTestServer(0, WithUnsignedDispatch()).Close())
		ts := NewTestServer(0, WithUnsignedDispatch())
		require.NoError(t, ts.Start())

		require.NoError(t, ts.Close())
		require.NoError(t, ts.Close())
	})

	t.Run("a server that stopped before names why", func(t *testing.T) {
		t.Parallel()

		broken := errors.New("the listener broke")
		ts := NewTestServer(0, WithUnsignedDispatch())
		ts.serving = tick.Open(context.Background(), 1)
		ts.serving.Go("test server", func(context.Context) (tick.None, error) { return tick.None{}, broken })

		err := ts.Close()

		require.ErrorIs(t, err, broken)
		assert.NotErrorIs(t, err, http.ErrServerClosed)
	})
}
