package redisadapter

import (
	"testing"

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
