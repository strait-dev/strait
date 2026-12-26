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

func countingRegistry(calls *atomic.Int64, failing *atomic.Bool) *Registry {
	registry := NewRegistry()
	registry.Register(NewChecker("database", func(context.Context) error {
		calls.Add(1)
		if failing != nil && failing.Load() {
			return errors.New("down")
		}
		return nil
	}))
	return registry
}

func TestREST166_AProbeReadsTheSampledVerdict(t *testing.T) {
	t.Parallel()

	t.Run("REST-166 a thousand probes run no check", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		sampler := NewSampler(countingRegistry(&calls, nil), SamplerConfig{Interval: time.Hour})
		sampler.Sample(t.Context())

		for range 1000 {
			require.Equal(t, StatusUp, sampler.Verdict(t.Context()).Status)
			last, ok := sampler.Last()
			require.True(t, ok)
			require.Equal(t, StatusUp, last.Status)
		}

		assert.EqualValues(t, 1, calls.Load())
	})

	t.Run("REST-166 the running sampler follows its checks", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		var failing atomic.Bool
		sampler := NewSampler(countingRegistry(&calls, &failing), SamplerConfig{Interval: 10 * time.Millisecond})
		sampler.Start(t.Context())
		t.Cleanup(sampler.Stop)
		require.Equal(t, StatusUp, sampler.Verdict(t.Context()).Status)

		failing.Store(true)

		require.Eventually(t, func() bool {
			return sampler.Verdict(t.Context()).Status == StatusDown
		}, 2*time.Second, 5*time.Millisecond)
	})

	t.Run("REST-166 Last never runs a check or waits", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		sampler := NewSampler(countingRegistry(&calls, nil), SamplerConfig{})

		_, ok := sampler.Last()

		assert.False(t, ok)
		assert.Zero(t, calls.Load())
	})
}

func TestREST167_AVerdictHasADeadline(t *testing.T) {
	t.Parallel()

	t.Run("REST-167 with no sample yet the wait ends with the caller", func(t *testing.T) {
		t.Parallel()
		sampler := NewSampler(NewRegistry(), SamplerConfig{})
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()

		result := sampler.Verdict(ctx)

		assert.Equal(t, StatusDown, result.Status)
	})

	t.Run("REST-167 a hung check is cut off at the sample timeout", func(t *testing.T) {
		t.Parallel()
		registry := NewRegistry()
		registry.Register(NewChecker("database", func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		}))
		sampler := NewSampler(registry, SamplerConfig{Timeout: 30 * time.Millisecond})

		start := time.Now()
		sampler.Sample(t.Context())

		assert.Less(t, time.Since(start), time.Second)
		assert.Equal(t, StatusDown, sampler.Verdict(t.Context()).Status)
	})

	t.Run("REST-167 a verdict that stopped being refreshed is down", func(t *testing.T) {
		t.Parallel()
		var calls atomic.Int64
		now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		sampler := NewSampler(countingRegistry(&calls, nil), SamplerConfig{
			Interval: time.Second,
			Timeout:  time.Second,
			Now:      func() time.Time { return now },
		})
		sampler.Sample(t.Context())
		require.Equal(t, StatusUp, sampler.Verdict(t.Context()).Status)

		now = now.Add(5 * time.Second)

		result := sampler.Verdict(t.Context())
		assert.Equal(t, StatusDown, result.Status)
		require.Len(t, result.Components, 1)
		assert.Equal(t, "health_sampler", result.Components[0].Name)
	})
}
