package redisadapter

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// BenchmarkCommand is the cost the adapter adds to one command of a healthy
// Redis.
func BenchmarkCommand(b *testing.B) {
	server := miniredis.RunT(b)
	for _, bench := range []struct {
		name string
		hook redis.Hook
	}{
		{name: "client=plain"},
		{name: "client=adapter", hook: New(Config{})},
	} {
		b.Run(bench.name, func(b *testing.B) {
			client := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
			b.Cleanup(func() { _ = client.Close() })
			if bench.hook != nil {
				client.AddHook(bench.hook)
			}
			ctx := With(b.Context(), RateLimit)
			if err := client.Set(ctx, "key", "value", 0).Err(); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := client.Get(ctx, "key").Err(); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkUnanswered is what the adapter costs a request on its failure paths:
// a miss, which is a reply that is not a value, and a call an open breaker
// refuses, which is every call during an outage.
func BenchmarkUnanswered(b *testing.B) {
	server := miniredis.RunT(b)
	b.Run("reply=miss", func(b *testing.B) {
		client := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
		b.Cleanup(func() { _ = client.Close() })
		client.AddHook(New(Config{}))
		ctx := With(b.Context(), Cache)
		b.ReportAllocs()
		for b.Loop() {
			if err := client.Get(ctx, "absent").Err(); !errors.Is(err, redis.Nil) {
				b.Fatal(err)
			}
		}
	})
	b.Run("breaker=open", func(b *testing.B) {
		// The breaker logs when it opens, in the middle of the result line.
		previous := slog.Default()
		slog.SetDefault(slog.New(slog.DiscardHandler))
		b.Cleanup(func() { slog.SetDefault(previous) })
		client := redis.NewClient(&redis.Options{Addr: server.Addr(), ContextTimeoutEnabled: true})
		b.Cleanup(func() { _ = client.Close() })
		client.AddHook(New(Config{Failures: 1, Cooldown: time.Hour}))
		client.AddHook(unreachable{})
		ctx := With(b.Context(), Cache)
		_ = client.Get(ctx, "key").Err()
		b.ReportAllocs()
		for b.Loop() {
			if err := client.Get(ctx, "key").Err(); !errors.Is(err, ErrUnavailable) {
				b.Fatal(err)
			}
		}
	})
}

// unreachable fails every command without a network, as a lost Redis would.
type unreachable struct{}

func (unreachable) DialHook(next redis.DialHook) redis.DialHook { return next }

func (unreachable) ProcessHook(redis.ProcessHook) redis.ProcessHook {
	return func(context.Context, redis.Cmder) error { return errors.New("redis is away") }
}

func (unreachable) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return next
}

// BenchmarkClosedBreaker is the adapter alone, without a network: what each command pays for its
// deadline and for a breaker that is closed. The parallel case is a busy server, whose commands all
// share the breaker of their class.
func BenchmarkClosedBreaker(b *testing.B) {
	process := New(Config{Connections: 100}).ProcessHook(func(context.Context, redis.Cmder) error { return nil })
	ctx := With(context.Background(), RateLimit)
	cmd := redis.NewStatusCmd(ctx, "ping")
	b.Run("callers=one", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if err := process(ctx, cmd); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("callers=many", func(b *testing.B) {
		b.ReportAllocs()
		b.SetParallelism(16)
		b.RunParallel(func(pb *testing.PB) {
			for pb.Next() {
				if err := process(ctx, cmd); err != nil {
					b.Error(err)
					return
				}
			}
		})
	})
}
