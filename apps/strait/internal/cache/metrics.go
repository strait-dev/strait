package cache

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

var (
	cacheMetricsOnce sync.Once
	cacheOpsTotal    metric.Int64Counter
	cacheFailOpen    metric.Int64Counter
	cacheCASRejects  metric.Int64Counter
	cacheBusEvents   metric.Int64Counter
	cacheBusLag      metric.Float64Histogram
	cacheBusFlushes  metric.Int64Counter
)

func initCacheMetrics() {
	cacheMetricsOnce.Do(func() {
		meter := otel.Meter("strait/cache")
		cacheOpsTotal, _ = meter.Int64Counter("strait_cache_operations_total",
			metric.WithDescription("Cache lookups and writes, by namespace and result"))
		cacheFailOpen, _ = meter.Int64Counter("strait_cache_fail_open_total",
			metric.WithDescription("Cache operations that failed and were passed over, by namespace and operation"))
		cacheCASRejects, _ = meter.Int64Counter("strait_cache_cas_rejects_total",
			metric.WithDescription("Cache writes refused because a newer value was there"))
		cacheBusEvents, _ = meter.Int64Counter("strait_cachebus_events_total",
			metric.WithDescription("Cache invalidation messages, by action, namespace and direction"))
		cacheBusLag, _ = meter.Float64Histogram("strait_cachebus_lag_seconds",
			metric.WithDescription("Time from the send of a cache invalidation message to its receipt"))
		cacheBusFlushes, _ = meter.Int64Counter("strait_cachebus_flushes_total",
			metric.WithDescription("Local cache flushes after bus messages may have been lost"))
	})
}

type cacheLabelsKey struct {
	namespace string
	second    string
	third     string
}

var (
	cacheOpOptions        sync.Map
	cacheFailOpenOptions  sync.Map
	cacheCASRejectOptions sync.Map
	cacheBusEventOptions  sync.Map
	cacheBusLagOptions    sync.Map
)

func recordCacheOperation(ctx context.Context, namespace, result string) { //nolint:contextcheck // a nil ctx still records the metric
	initCacheMetrics()
	if ctx == nil {
		ctx = context.Background()
	}
	cacheOpsTotal.Add(ctx, 1, cachedCacheOpOption(namespace, result)) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordCacheFailOpen(ctx context.Context, namespace, operation string) { //nolint:contextcheck // a nil ctx still records the metric
	initCacheMetrics()
	if ctx == nil {
		ctx = context.Background()
	}
	cacheFailOpen.Add(ctx, 1, cachedCacheFailOpenOption(namespace, operation)) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordCacheCASReject(ctx context.Context, namespace string) { //nolint:contextcheck // a nil ctx still records the metric
	initCacheMetrics()
	if ctx == nil {
		ctx = context.Background()
	}
	cacheCASRejects.Add(ctx, 1, cachedCacheCASRejectOption(namespace)) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordCacheBusFlush(ctx context.Context, reason string) {
	initCacheMetrics()
	cacheBusFlushes.Add(ctx, 1, metric.WithAttributes(attribute.String("reason", reason))) //nolint:nilaway // OTel returns a usable instrument alongside any error
}

func recordCacheBusEvent(ctx context.Context, action, namespace, direction string, sentAt time.Time) { //nolint:contextcheck // a nil ctx still records the metric
	initCacheMetrics()
	if ctx == nil {
		ctx = context.Background()
	}
	cacheBusEvents.Add(ctx, 1, cachedCacheBusEventOption(action, namespace, direction)) //nolint:nilaway // OTel returns a usable instrument alongside any error
	if !sentAt.IsZero() && direction == "receive" {
		cacheBusLag.Record(ctx, time.Since(sentAt).Seconds(), cachedCacheBusLagOption(action, namespace)) //nolint:nilaway // OTel returns a usable instrument alongside any error
	}
}

func cachedCacheOpOption(namespace, result string) metric.AddOption {
	key := cacheLabelsKey{namespace: namespace, second: result}
	if cached, ok := cacheOpOptions.Load(key); ok {
		if option, ok := cached.(metric.AddOption); ok {
			return option
		}
	}
	option := metric.WithAttributes(
		attribute.String("namespace", namespace),
		attribute.String("tier", "l2"),
		attribute.String("result", result),
	)
	if previous, loaded := cacheOpOptions.LoadOrStore(key, option); loaded {
		if existing, ok := previous.(metric.AddOption); ok {
			return existing
		}
	}
	return option
}

func cachedCacheFailOpenOption(namespace, operation string) metric.AddOption {
	key := cacheLabelsKey{namespace: namespace, second: operation}
	if cached, ok := cacheFailOpenOptions.Load(key); ok {
		if option, ok := cached.(metric.AddOption); ok {
			return option
		}
	}
	option := metric.WithAttributes(
		attribute.String("namespace", namespace),
		attribute.String("operation", operation),
	)
	if previous, loaded := cacheFailOpenOptions.LoadOrStore(key, option); loaded {
		if existing, ok := previous.(metric.AddOption); ok {
			return existing
		}
	}
	return option
}

func cachedCacheCASRejectOption(namespace string) metric.AddOption {
	key := cacheLabelsKey{namespace: namespace}
	if cached, ok := cacheCASRejectOptions.Load(key); ok {
		if option, ok := cached.(metric.AddOption); ok {
			return option
		}
	}
	option := metric.WithAttributes(attribute.String("namespace", namespace))
	if previous, loaded := cacheCASRejectOptions.LoadOrStore(key, option); loaded {
		if existing, ok := previous.(metric.AddOption); ok {
			return existing
		}
	}
	return option
}

func cachedCacheBusEventOption(action, namespace, direction string) metric.AddOption {
	key := cacheLabelsKey{namespace: namespace, second: action, third: direction}
	if cached, ok := cacheBusEventOptions.Load(key); ok {
		if option, ok := cached.(metric.AddOption); ok {
			return option
		}
	}
	option := metric.WithAttributes(
		attribute.String("action", action),
		attribute.String("namespace", namespace),
		attribute.String("direction", direction),
	)
	if previous, loaded := cacheBusEventOptions.LoadOrStore(key, option); loaded {
		if existing, ok := previous.(metric.AddOption); ok {
			return existing
		}
	}
	return option
}

func cachedCacheBusLagOption(action, namespace string) metric.RecordOption {
	key := cacheLabelsKey{namespace: namespace, second: action}
	if cached, ok := cacheBusLagOptions.Load(key); ok {
		if option, ok := cached.(metric.RecordOption); ok {
			return option
		}
	}
	option := metric.WithAttributes(
		attribute.String("action", action),
		attribute.String("namespace", namespace),
	)
	if previous, loaded := cacheBusLagOptions.LoadOrStore(key, option); loaded {
		if existing, ok := previous.(metric.RecordOption); ok {
			return existing
		}
	}
	return option
}
