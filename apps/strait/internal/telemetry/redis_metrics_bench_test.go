package telemetry

import (
	"context"
	"testing"

	"github.com/redis/go-redis/v9"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
)

// BenchmarkRedisMetricsHook is one Redis command through the metrics hook with
// a real SDK meter behind it. Every command of the process pays it, from the
// cache, the rate limiters and the pub/sub.
func BenchmarkRedisMetricsHook(b *testing.B) {
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
	b.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	hook := newRedisMetricsHook(
		newRedisRuntimeMetrics(provider.Meter("redis-metrics-bench")),
		"primary",
		redisMetricsStatsProvider{stats: &redis.PoolStats{TotalConns: 5, IdleConns: 2}},
	)
	ctx := context.Background()
	process := hook.ProcessHook(func(context.Context, redis.Cmder) error { return nil })
	cmd := redis.NewStringCmd(ctx, "GET", "cache-key")
	b.ReportAllocs()
	for b.Loop() {
		_ = process(ctx, cmd)
	}
}
