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
		provider.Meter("redis-metrics-bench"),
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

// BenchmarkRedisMetricsHookParallel is many requests issuing Redis commands at
// once, with the pool statistics of a real client behind the hook.
func BenchmarkRedisMetricsHookParallel(b *testing.B) {
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(sdkmetric.NewManualReader()))
	b.Cleanup(func() { _ = provider.Shutdown(context.Background()) })
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	b.Cleanup(func() { _ = client.Close() })
	hook := newRedisMetricsHook(provider.Meter("redis-metrics-bench"), "primary", client)
	process := hook.ProcessHook(func(context.Context, redis.Cmder) error { return nil })
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		cmd := redis.NewStringCmd(b.Context(), "GET", "cache-key")
		for pb.Next() {
			_ = process(b.Context(), cmd)
		}
	})
}
