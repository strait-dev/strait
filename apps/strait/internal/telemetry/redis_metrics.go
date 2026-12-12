package telemetry

import (
	"context"
	"errors"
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
	metrics  redisRuntimeMetrics
	poolName string
	// poolAttrs is the pool attribute set, built once: every command records
	// the pool gauge, and WithAttributes builds and sorts a set on each call.
	poolAttrs metric.MeasurementOption
	stats     redisPoolStatsProvider
	waits     *redisPoolWaitState
	commands  *redisCommandAttrs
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

type redisRuntimeMetrics struct {
	commandDuration metric.Float64Histogram
	poolActive      metric.Int64Gauge
	poolWaits       metric.Int64Counter
	poolWaitSeconds metric.Float64Counter
	poolTimeouts    metric.Int64Counter
}

// redisPoolWaitState remembers the cumulative pool counters last reported, so
// each command records only the growth since the previous one.
type redisPoolWaitState struct {
	mu       sync.Mutex
	waits    uint32
	waitNs   int64
	timeouts uint32
}

type redisPoolStatsProvider interface {
	PoolStats() *redis.PoolStats
}

func NewRedisMetricsHook(poolName string, stats redisPoolStatsProvider) redis.Hook {
	return newRedisMetricsHook(newRedisRuntimeMetrics(otel.Meter("strait/redis")), poolName, stats)
}

func newRedisRuntimeMetrics(meter metric.Meter) redisRuntimeMetrics {
	commandDuration, _ := meter.Float64Histogram(
		"strait_redis_command_duration_seconds",
		metric.WithDescription("Redis command duration by command and outcome"),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1),
	)
	poolActive, _ := meter.Int64Gauge(
		"strait_redis_pool_active",
		metric.WithDescription("Redis active connections in the client pool"),
	)
	poolWaits, _ := meter.Int64Counter(
		"strait_redis_pool_waits_total",
		metric.WithDescription("Times a Redis command waited for a free pooled connection"),
	)
	poolWaitSeconds, _ := meter.Float64Counter(
		"strait_redis_pool_wait_seconds_total",
		metric.WithDescription("Total time Redis commands waited for a free pooled connection"),
		metric.WithUnit("s"),
	)
	poolTimeouts, _ := meter.Int64Counter(
		"strait_redis_pool_timeouts_total",
		metric.WithDescription("Times a Redis command gave up waiting for a pooled connection"),
	)
	return redisRuntimeMetrics{
		commandDuration: commandDuration,
		poolActive:      poolActive,
		poolWaits:       poolWaits,
		poolWaitSeconds: poolWaitSeconds,
		poolTimeouts:    poolTimeouts,
	}
}

func newRedisMetricsHook(metrics redisRuntimeMetrics, poolName string, stats redisPoolStatsProvider) redis.Hook {
	poolName = strings.TrimSpace(poolName)
	if poolName == "" {
		poolName = "default"
	}
	return redisMetricsHook{
		metrics:   metrics,
		poolName:  poolName,
		poolAttrs: metric.WithAttributes(attribute.String("pool", poolName)),
		stats:     stats,
		waits:     &redisPoolWaitState{},
		commands:  &redisCommandAttrs{},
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
		h.recordPool(ctx)
		return err
	}
}

func (h redisMetricsHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		started := time.Now()
		err := next(ctx, cmds)
		h.recordCommand(ctx, "pipeline", time.Since(started), err)
		h.recordPool(ctx)
		return err
	}
}

func (h redisMetricsHook) recordCommand(ctx context.Context, command string, duration time.Duration, err error) {
	h.metrics.commandDuration.Record(ctx, duration.Seconds(),
		h.commands.option(normalizeRedisCommand(command), redisCommandOutcome(err)))
}

func (h redisMetricsHook) recordPool(ctx context.Context) {
	if h.stats == nil {
		return
	}
	// The counters only grow in the order they are read. Read outside the lock,
	// an older read could be recorded after a newer one, and the unsigned
	// difference would wrap to about four billion.
	h.waits.mu.Lock()
	stats := h.stats.PoolStats()
	if stats == nil {
		h.waits.mu.Unlock()
		return
	}
	waits, timeouts := stats.WaitCount-h.waits.waits, stats.Timeouts-h.waits.timeouts
	waitNs := stats.WaitDurationNs - h.waits.waitNs
	h.waits.waits, h.waits.timeouts, h.waits.waitNs = stats.WaitCount, stats.Timeouts, stats.WaitDurationNs
	h.waits.mu.Unlock()

	active := int64(0)
	if stats.TotalConns > stats.IdleConns {
		active = int64(stats.TotalConns - stats.IdleConns)
	}
	attrs := h.poolAttrs
	h.metrics.poolActive.Record(ctx, active, attrs)

	if waits > 0 && h.metrics.poolWaits != nil {
		h.metrics.poolWaits.Add(ctx, int64(waits), attrs)
	}
	if waitNs > 0 && h.metrics.poolWaitSeconds != nil {
		h.metrics.poolWaitSeconds.Add(ctx, time.Duration(waitNs).Seconds(), attrs)
	}
	if timeouts > 0 && h.metrics.poolTimeouts != nil {
		h.metrics.poolTimeouts.Add(ctx, int64(timeouts), attrs)
	}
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
