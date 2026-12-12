package telemetry

import (
	"context"
	"errors"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sourcegraph/conc"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

type redisMetricsStatsProvider struct {
	stats *redis.PoolStats
}

func (p redisMetricsStatsProvider) PoolStats() *redis.PoolStats {
	return p.stats
}

func TestRedisMetricsHookRecordsCommandOutcomesAndPool(t *testing.T) {
	t.Parallel()

	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() {
		require.NoError(t,
			provider.Shutdown(context.
				Background()))
	})

	hook := newRedisMetricsHook(
		newRedisRuntimeMetrics(provider.Meter("redis-metrics-test")),
		"primary",
		redisMetricsStatsProvider{stats: &redis.PoolStats{TotalConns: 5, IdleConns: 2}},
	)
	ctx := context.Background()
	require.NoError(t,
		hook.ProcessHook(func(
			context.Context, redis.Cmder,
		) error {
			return nil
		})(ctx, redis.NewStringCmd(ctx, "GET", "cache-key")))

	if err := hook.ProcessHook(func(context.Context, redis.Cmder) error {
		return redis.Nil
	})(ctx, redis.NewStringCmd(ctx, "GET", "missing-key")); !errors.Is(err, redis.Nil) {
		require.ErrorIs(t, err, redis.Nil)
	}
	require.Error(t, hook.
		ProcessPipelineHook(func(context.Context, []redis.Cmder) error {
			return errors.New("redis unavailable")
		})(ctx, []redis.Cmder{redis.NewStringCmd(ctx, "SET", "cache-key", "value")}))

	histogram := collectRedisHistogram(t, reader, "strait_redis_command_duration_seconds")
	assertRedisHistogramPoint(t, histogram, map[string]string{"command": "get", "outcome": "success"})
	assertRedisHistogramPoint(t, histogram, map[string]string{"command": "get", "outcome": "miss"})
	assertRedisHistogramPoint(t, histogram, map[string]string{"command": "pipeline", "outcome": "error"})

	gauge := collectRedisGauge(t, reader, "strait_redis_pool_active")
	assertRedisGaugePoint(t, gauge, 3, map[string]string{"pool": "primary"})
}

func TestRedisMetricsNormalization(t *testing.T) {
	t.Parallel()

	require.Equal(t, "client",
		normalizeRedisCommand(" CLIENT LIST "))
	require.Equal(t, "unknown",
		normalizeRedisCommand(""))
	require.Equal(t, "miss",
		redisCommandOutcome(redis.Nil))
	require.Equal(t, "error",
		redisCommandOutcome(errors.New("boom")))
}

func collectRedisHistogram(t *testing.T, reader *sdkmetric.ManualReader, name string) metricdata.Histogram[float64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t,
		reader.Collect(context.
			Background(), &rm))

	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != name {
				continue
			}
			histogram, ok := metric.Data.(metricdata.Histogram[float64])
			require.True(t, ok)

			return histogram
		}
	}
	require.Failf(t, "metric not collected", "%s", name)
	return metricdata.Histogram[float64]{}
}

func collectRedisGauge(t *testing.T, reader *sdkmetric.ManualReader, name string) metricdata.Gauge[int64] {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t,
		reader.Collect(context.
			Background(), &rm))

	for _, scope := range rm.ScopeMetrics {
		for _, metric := range scope.Metrics {
			if metric.Name != name {
				continue
			}
			gauge, ok := metric.Data.(metricdata.Gauge[int64])
			require.True(t, ok)

			return gauge
		}
	}
	require.Failf(t, "metric not collected", "%s", name)
	return metricdata.Gauge[int64]{}
}

func assertRedisHistogramPoint(t *testing.T, histogram metricdata.Histogram[float64], attrs map[string]string) {
	t.Helper()
	for _, point := range histogram.DataPoints {
		if redisAttrsMatch(point.Attributes.ToSlice(), attrs) && point.Count > 0 {
			return
		}
	}
	require.Failf(t, "histogram point not found", "attrs=%v points=%#v", attrs, histogram.DataPoints)
}

func assertRedisGaugePoint(t *testing.T, gauge metricdata.Gauge[int64], value int64, attrs map[string]string) {
	t.Helper()
	for _, point := range gauge.DataPoints {
		if point.Value == value && redisAttrsMatch(point.Attributes.ToSlice(), attrs) {
			return
		}
	}
	require.Failf(t, "gauge point not found", "value=%d attrs=%v points=%#v", value, attrs, gauge.DataPoints)
}

func redisAttrsMatch(got []attribute.KeyValue, want map[string]string) bool {
	values := make(map[string]string, len(got))
	for _, kv := range got {
		values[string(kv.Key)] = kv.Value.AsString()
	}
	for key, wantValue := range want {
		if values[key] != wantValue {
			return false
		}
	}
	return true
}

func TestRedisCommandAttrsAreCachedAndBounded(t *testing.T) {
	t.Parallel()

	attrs := &redisCommandAttrs{}
	first := attrs.option("get", "success")
	require.Equal(t, first, attrs.option("get", "success"), "the same pair returns the cached option")
	require.EqualValues(t, 1, attrs.size.Load())

	for i := range 2 * maxRedisCommandAttrs {
		attrs.option("cmd-"+strconv.Itoa(i), "success")
	}
	require.LessOrEqual(t, attrs.size.Load(), int32(maxRedisCommandAttrs), "the cache stops growing at its bound")
}

// staleReadStats gives its first reader the older counters, and only once the
// test lets it go.
type staleReadStats struct {
	calls   atomic.Int64
	read    chan struct{}
	release chan struct{}
}

func (s *staleReadStats) PoolStats() *redis.PoolStats {
	if s.calls.Add(1) == 1 {
		close(s.read)
		<-s.release
		return &redis.PoolStats{WaitCount: 1, WaitDurationNs: int64(time.Second), Timeouts: 1}
	}
	return &redis.PoolStats{WaitCount: 2, WaitDurationNs: int64(2 * time.Second), Timeouts: 2}
}

func TestRedisMetricsHookConcurrentPoolReads(t *testing.T) {
	t.Parallel()
	t.Run("OBS-099 a command that read the pool counters earlier does not record them later", func(t *testing.T) {
		t.Parallel()
		reader := sdkmetric.NewManualReader()
		provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
		stats := &staleReadStats{read: make(chan struct{}), release: make(chan struct{})}
		hook := newRedisMetricsHook(newRedisRuntimeMetrics(provider.Meter("obs099")), "primary", stats)
		command := func() {
			assert.NoError(t, hook.ProcessHook(func(context.Context, redis.Cmder) error { return nil })(
				t.Context(), redis.NewStringCmd(t.Context(), "GET", "key")))
		}

		var wg conc.WaitGroup
		wg.Go(command)
		<-stats.read
		second := make(chan struct{})
		wg.Go(func() {
			defer close(second)
			command()
		})
		// The second command either finishes first or waits for the first one's turn.
		select {
		case <-second:
		case <-time.After(50 * time.Millisecond):
		}
		close(stats.release)
		wg.Wait()

		assert.Equal(t, int64(2), collectRedisSum(t, reader, "strait_redis_pool_waits_total"))
		assert.Equal(t, int64(2), collectRedisSum(t, reader, "strait_redis_pool_timeouts_total"))
	})
}

func collectRedisSum(t *testing.T, reader *sdkmetric.ManualReader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &rm))
	for _, scope := range rm.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == name {
				sum, ok := m.Data.(metricdata.Sum[int64])
				require.True(t, ok)
				require.Len(t, sum.DataPoints, 1)
				return sum.DataPoints[0].Value
			}
		}
	}
	require.Failf(t, "metric not collected", "%s", name)
	return 0
}
