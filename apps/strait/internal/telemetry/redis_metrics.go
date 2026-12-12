package telemetry

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type redisMetricsHook struct {
	duration metric.Float64Histogram
	commands *redisCommandAttrs
}

// redisCommandAttrs caches the attribute option of each command and outcome
// pair. Commands come from this process's own call sites, so the set is a few
// dozen entries; a bound keeps a misuse from growing it without limit, past
// which an option is built per call as before.
type redisCommandAttrs struct {
	options sync.Map // redisCommandKey -> metric.MeasurementOption
	size    atomic.Int32
}

type redisCommandKey struct{ command, outcome string }

const maxRedisCommandAttrs = 512

func (c *redisCommandAttrs) option(command, outcome string) metric.MeasurementOption {
	key := redisCommandKey{command: command, outcome: outcome}
	if cached, ok := c.options.Load(key); ok {
		if option, ok := cached.(metric.MeasurementOption); ok {
			return option
		}
	}
	option := metric.WithAttributes(
		attribute.String("command", command),
		attribute.String("outcome", outcome),
	)
	if c.size.Load() < maxRedisCommandAttrs {
		if _, loaded := c.options.LoadOrStore(key, option); !loaded {
			c.size.Add(1)
		}
	}
	return option
}

type redisPoolStatsProvider interface {
	PoolStats() *redis.PoolStats
}

// NewRedisMetricsHook times the commands of a client and reports its pool. The
// client lives as long as the process: the pool is reported until the end.
func NewRedisMetricsHook(poolName string, stats redisPoolStatsProvider) redis.Hook {
	return newRedisMetricsHook(otel.Meter("strait/redis"), poolName, stats)
}

func newRedisMetricsHook(meter metric.Meter, poolName string, stats redisPoolStatsProvider) redis.Hook {
	duration, _ := meter.Float64Histogram(
		"strait_redis_command_duration_seconds",
		metric.WithDescription("Redis command duration by command and outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
	)
	poolName = strings.TrimSpace(poolName)
	if poolName == "" {
		poolName = "default"
	}
	if stats != nil {
		observeRedisPool(meter, metric.WithAttributes(attribute.String("pool", poolName)), stats)
	}
	return redisMetricsHook{duration: duration, commands: &redisCommandAttrs{}}
}

// observeRedisPool reads the pool's statistics when metrics are collected. They
// are behind the pool's own lock, so a command must not read them.
func observeRedisPool(meter metric.Meter, pool metric.MeasurementOption, stats redisPoolStatsProvider) {
	active, _ := meter.Int64ObservableGauge(
		"strait_redis_pool_active",
		metric.WithDescription("Redis active connections in the client pool"),
	)
	waits, _ := meter.Int64ObservableCounter(
		"strait_redis_pool_waits_total",
		metric.WithDescription("Times a Redis command waited for a free pooled connection"),
	)
	waitSeconds, _ := meter.Float64ObservableCounter(
		"strait_redis_pool_wait_seconds_total",
		metric.WithDescription("Total time Redis commands waited for a free pooled connection"),
		metric.WithUnit("s"),
	)
	timeouts, _ := meter.Int64ObservableCounter(
		"strait_redis_pool_timeouts_total",
		metric.WithDescription("Times a Redis command gave up waiting for a pooled connection"),
	)
	_, err := meter.RegisterCallback(func(_ context.Context, observer metric.Observer) error {
		now := stats.PoolStats()
		if now == nil {
			return nil
		}
		// The two counts are not read together, so idle can pass total.
		observer.ObserveInt64(active, max(int64(now.TotalConns)-int64(now.IdleConns), 0), pool)
		observer.ObserveInt64(waits, int64(now.WaitCount), pool)
		observer.ObserveFloat64(waitSeconds, time.Duration(now.WaitDurationNs).Seconds(), pool)
		observer.ObserveInt64(timeouts, int64(now.Timeouts), pool)
		return nil
	}, active, waits, waitSeconds, timeouts)
	if err != nil {
		slog.Warn("redis pool metrics are not reported", "error", err)
	}
}

func (h redisMetricsHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (h redisMetricsHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		started := time.Now()
		err := next(ctx, cmd)
		h.recordCommand(ctx, cmd.Name(), time.Since(started), err)
		return err
	}
}

func (h redisMetricsHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		started := time.Now()
		err := next(ctx, cmds)
		h.recordCommand(ctx, "pipeline", time.Since(started), err)
		return err
	}
}

func (h redisMetricsHook) recordCommand(ctx context.Context, command string, duration time.Duration, err error) {
	h.duration.Record(ctx, duration.Seconds(),
		h.commands.option(normalizeRedisCommand(command), redisCommandOutcome(err)))
}

func normalizeRedisCommand(command string) string {
	command = strings.ToLower(strings.TrimSpace(command))
	if command == "" {
		return "unknown"
	}
	if idx := strings.IndexAny(command, " \t\r\n"); idx >= 0 {
		command = command[:idx]
	}
	return command
}

func redisCommandOutcome(err error) string {
	if err == nil {
		return "success"
	}
	if errors.Is(err, redis.Nil) {
		return "miss"
	}
	return "error"
}
