package telemetry

import (
	"context"
	"testing"

	"github.com/getsentry/sentry-go"
	"github.com/redis/go-redis/v9"
)

var scrubBenchInputs = []struct {
	name  string
	input string
}{
	{"clean_message", "redis command"},
	{"clean_sql", "SELECT id, project_id, job_id, state, attempt FROM runs WHERE id = $1 AND project_id = $2 FOR UPDATE"},
	{"postgres_url", "dial postgres://user:hunter2@db.internal:5432/strait failed: connection refused"},
	{"bearer_token", "upstream rejected Bearer abcdef0123456789abcdef0123456789"},
	{"query_secret", "GET /hook?token=abcdef0123456789&other=1 failed"},
}

// BenchmarkScrubSecrets covers the strings breadcrumbs, tags and error values
// carry: most hold no secret at all.
func BenchmarkScrubSecrets(b *testing.B) {
	for _, tc := range scrubBenchInputs {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var out string
			for b.Loop() {
				out = ScrubSecrets(tc.input)
			}
			_ = out
		})
	}
}

// BenchmarkAddSentryBreadcrumb is one breadcrumb on a request hub, as the
// worker and the Redis hook add one for every run and every command.
func BenchmarkAddSentryBreadcrumb(b *testing.B) {
	hub := sentry.NewHub(nil, sentry.NewScope())
	ctx := sentry.SetHubOnContext(context.Background(), hub)
	data := map[string]any{
		"cmd":         "get",
		"duration_ms": int64(1),
	}
	b.ReportAllocs()
	for b.Loop() {
		AddSentryBreadcrumb(ctx, "cache.redis", "redis command", data)
	}
}

// BenchmarkRedisBreadcrumbHook is one Redis command through the hook on a
// process whose Sentry is off: no breadcrumb can ever be read, so the hook
// should cost no more than the command it wraps.
func BenchmarkRedisBreadcrumbHook(b *testing.B) {
	ctx := sentry.SetHubOnContext(context.Background(), sentry.NewHub(nil, sentry.NewScope()))
	hook := RedisBreadcrumbHook{}.ProcessHook(func(context.Context, redis.Cmder) error { return nil })
	cmd := redis.NewStringCmd(ctx, "get", "key")
	b.Run("sentry_on", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			_ = hook(ctx, cmd)
		}
	})
	b.Run("sentry_off", func(b *testing.B) {
		restore := disableSentryForTest()
		defer restore()
		b.ReportAllocs()
		for b.Loop() {
			_ = hook(ctx, cmd)
		}
	})
}
