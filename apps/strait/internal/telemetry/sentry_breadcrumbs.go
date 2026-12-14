package telemetry

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/redis/go-redis/v9"
)

const maxBreadcrumbMessageBytes = 512

type (
	sentryBreadcrumbStartKey struct{}
	sentryBreadcrumbSQLKey   struct{}
)

// AddSentryBreadcrumb records a breadcrumb on the request hub when present.
func AddSentryBreadcrumb(ctx context.Context, category, message string, data map[string]any) {
	if sentryOff.Load() {
		return
	}
	hub := sentry.GetHubFromContext(ctx)
	if hub == nil {
		return
	}
	bc := &sentry.Breadcrumb{
		Type:      "default",
		Category:  category,
		Message:   message,
		Timestamp: time.Now(),
		Data:      data,
	}
	bc = sanitizeSentryBreadcrumb(bc)
	if bc == nil {
		return
	}
	hub.AddBreadcrumb(bc, nil)
}

type SentryPGXTracer struct{}

var (
	_ pgx.QueryTracer = SentryPGXTracer{}
	_ pgx.BatchTracer = SentryPGXTracer{}
)

func (SentryPGXTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if sentryOff.Load() {
		return ctx
	}
	ctx = context.WithValue(ctx, sentryBreadcrumbStartKey{}, time.Now())
	return context.WithValue(ctx, sentryBreadcrumbSQLKey{}, data.SQL)
}

func (SentryPGXTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryEndData) {
	sql, _ := ctx.Value(sentryBreadcrumbSQLKey{}).(string)
	if sql == "" {
		return
	}
	addSQLBreadcrumb(ctx, sql, data.CommandTag, data.Err)
}

func addSQLBreadcrumb(ctx context.Context, sql string, tag pgconn.CommandTag, err error) {
	bcData := map[string]any{
		"sql":     normalizeSQL(sql),
		"command": tag.String(),
	}
	if started, ok := ctx.Value(sentryBreadcrumbStartKey{}).(time.Time); ok {
		bcData["duration_ms"] = time.Since(started).Milliseconds()
	}
	if err != nil {
		bcData["error"] = err.Error()
	}
	AddSentryBreadcrumb(ctx, "db.sql", "postgres query", bcData)
}

// TraceBatchStart implements pgx.BatchTracer.
func (SentryPGXTracer) TraceBatchStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceBatchStartData) context.Context {
	if sentryOff.Load() {
		return ctx
	}
	return context.WithValue(ctx, sentryBreadcrumbStartKey{}, time.Now())
}

// TraceBatchQuery implements pgx.BatchTracer.
func (SentryPGXTracer) TraceBatchQuery(ctx context.Context, _ *pgx.Conn, data pgx.TraceBatchQueryData) {
	if sentryOff.Load() {
		return
	}
	addSQLBreadcrumb(ctx, data.SQL, data.CommandTag, data.Err)
}

// TraceBatchEnd implements pgx.BatchTracer.
func (SentryPGXTracer) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData) {}

type RedisBreadcrumbHook struct{}

func (RedisBreadcrumbHook) DialHook(next redis.DialHook) redis.DialHook {
	return next
}

func (RedisBreadcrumbHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if sentryOff.Load() {
			return next(ctx, cmd)
		}
		started := time.Now()
		err := next(ctx, cmd)
		data := map[string]any{
			"cmd":         strings.ToLower(cmd.Name()),
			"duration_ms": time.Since(started).Milliseconds(),
		}
		if err != nil && !errors.Is(err, redis.Nil) {
			data["error"] = err.Error()
		}
		AddSentryBreadcrumb(ctx, "cache.redis", "redis command", data)
		return err
	}
}

func (RedisBreadcrumbHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if sentryOff.Load() {
			return next(ctx, cmds)
		}
		started := time.Now()
		err := next(ctx, cmds)
		data := map[string]any{
			"cmd_count":   len(cmds),
			"duration_ms": time.Since(started).Milliseconds(),
			"first_cmd":   firstRedisCommandName(cmds),
		}
		if err != nil && !errors.Is(err, redis.Nil) {
			data["error"] = err.Error()
		}
		AddSentryBreadcrumb(ctx, "cache.redis", "redis pipeline", data)
		return err
	}
}

func sanitizeBreadcrumbData(data map[string]any) map[string]any {
	if len(data) == 0 {
		return nil
	}
	clean, _ := sanitizeBreadcrumbMap(data, 0)
	return clean
}

// sanitizeBreadcrumbMap copies values only when a key is dropped or a value
// changes, so a clean map pays no allocation.
func sanitizeBreadcrumbMap(values map[string]any, depth int) (map[string]any, bool) {
	if len(values) == 0 {
		return nil, true
	}
	if depth > maxSentrySanitizeDepth {
		return map[string]any{}, true
	}
	var out map[string]any
	for key, value := range values {
		if shouldDropBreadcrumbDataKey(key) {
			if out == nil {
				out = maps.Clone(values)
			}
			delete(out, key)
			continue
		}
		clean, changed := sanitizeBreadcrumbValue(key, value, depth+1)
		if !changed {
			continue
		}
		if out == nil {
			out = maps.Clone(values)
		}
		out[key] = clean
	}
	if out != nil {
		return out, true
	}
	return values, false
}

func sanitizeSentryBreadcrumb(breadcrumb *sentry.Breadcrumb) *sentry.Breadcrumb {
	if breadcrumb == nil {
		return nil
	}
	breadcrumb.Message = truncateBreadcrumbValue(ScrubSecrets(breadcrumb.Message), maxBreadcrumbMessageBytes)
	breadcrumb.Data = sanitizeBreadcrumbData(breadcrumb.Data)
	if breadcrumb.Message == "" && breadcrumb.Category == "" && len(breadcrumb.Data) == 0 {
		return nil
	}
	return breadcrumb
}

// sanitizeBreadcrumbValue sanitizes one breadcrumb value. The second result is
// false when the value is already clean, so the caller can keep its map.
//
//nolint:gocognit,gocyclo,cyclop,maintidx // one branch per value kind keeps the clean path allocation-free
func sanitizeBreadcrumbValue(key string, value any, depth int) (any, bool) {
	if depth > maxSentrySanitizeDepth {
		return "[TRUNCATED]", true
	}
	switch v := value.(type) {
	case string:
		sanitized := truncateBreadcrumbValue(SanitizeValue(key, v), maxBreadcrumbMessageBytes)
		if sanitized == v {
			return value, false
		}
		return sanitized, true
	case map[string]any:
		clean, changed := sanitizeBreadcrumbMap(v, depth)
		if !changed {
			return value, false
		}
		if clean == nil {
			clean = map[string]any{}
		}
		return clean, true
	case []any:
		limit := min(len(v), maxSentrySanitizeItems)
		changed := len(v) > limit
		var out []any
		for i := range limit {
			clean, itemChanged := sanitizeBreadcrumbValue(key, v[i], depth+1)
			if !itemChanged {
				continue
			}
			if out == nil {
				out = slices.Clone(v[:limit])
			}
			out[i] = clean
			changed = true
		}
		if !changed {
			return value, false
		}
		if out == nil {
			out = slices.Clone(v[:limit])
		}
		return out, true
	case []string:
		limit := min(len(v), maxSentrySanitizeItems)
		out := make([]any, 0, limit)
		changed := len(v) > limit
		for i := range limit {
			clean, itemChanged := sanitizeBreadcrumbValue(key, v[i], depth+1)
			if itemChanged {
				changed = true
			}
			out = append(out, clean)
		}
		if !changed {
			// Keep the existing []any shape for string slices.
			return out, true
		}
		return out, true
	default:
		return value, false
	}
}

// sanitizeSentryBreadcrumbValue is the value-level entry point used by tests.
func sanitizeSentryBreadcrumbValue(key string, value any, depth int) any {
	clean, _ := sanitizeBreadcrumbValue(key, value, depth)
	return clean
}

func truncateBreadcrumbValue(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	return value[:maxBytes]
}

func normalizeSQL(sql string) string {
	return truncateBreadcrumbValue(ScrubSecrets(strings.Join(strings.Fields(sql), " ")), maxBreadcrumbMessageBytes)
}

func firstRedisCommandName(cmds []redis.Cmder) string {
	if len(cmds) == 0 || cmds[0] == nil {
		return ""
	}
	return strings.ToLower(cmds[0].Name())
}
