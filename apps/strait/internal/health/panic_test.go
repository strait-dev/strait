package health

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckAll_REST166(t *testing.T) {
	t.Parallel()

	t.Run("REST-166 the panic of a check reaches the caller, after the other checks ended", func(t *testing.T) {
		t.Parallel()
		var ended atomic.Bool
		started := make(chan struct{})
		registry := NewRegistry()
		registry.Register(NewChecker("slow", func(context.Context) error {
			close(started)
			time.Sleep(20 * time.Millisecond)
			ended.Store(true)
			return nil
		}))
		registry.Register(NewChecker("broken", func(context.Context) error {
			<-started
			panic("check is broken")
		}))

		var raised any
		func() {
			defer func() { raised = recover() }()
			registry.CheckAll(t.Context())
		}()

		require.NotNil(t, raised)
		assert.Contains(t, raised, "check is broken")
		assert.Contains(t, raised, "panic_test.go", "the stack of the check is kept")
		assert.True(t, ended.Load())
	})

	t.Run("REST-166 every check runs when the context has already ended", func(t *testing.T) {
		t.Parallel()
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		registry := NewRegistry()
		for _, name := range []string{"database", "redis"} {
			registry.Register(NewChecker(name, func(ctx context.Context) error { return ctx.Err() }))
		}

		result := registry.CheckAll(ctx)

		assert.Equal(t, StatusDown, result.Status)
		for _, component := range result.Components {
			assert.Equal(t, StatusDown, component.Status)
		}
	})
}

func TestSamplerLoop_REST188(t *testing.T) {
	t.Parallel()

	t.Run("REST-188 a pass that panics does not end the samples", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		registry := NewRegistry()
		registry.Register(NewChecker("database", func(context.Context) error {
			if calls.Add(1) == 1 {
				panic("check is broken")
			}
			return errors.New("down")
		}))
		sampler := NewSampler(registry, SamplerConfig{Interval: time.Millisecond})
		sampler.Start(t.Context())
		t.Cleanup(sampler.Stop)

		require.Eventually(t, func() bool {
			result, ok := sampler.Last()
			return ok && result.Components[0].Error == "down"
		}, 5*time.Second, time.Millisecond)
	})

	t.Run("REST-188 Stop is safe without a Start and a second time", func(t *testing.T) {
		t.Parallel()
		sampler := NewSampler(NewRegistry(), SamplerConfig{Interval: time.Millisecond})
		sampler.Stop()
		sampler.Start(t.Context())
		sampler.Stop()
		sampler.Stop()
	})
}
