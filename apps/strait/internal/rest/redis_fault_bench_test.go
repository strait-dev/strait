package rest

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/store"
)

// redisRoundTrips counts the commands and pipelines a client sends.
type redisRoundTrips struct{ n atomic.Int64 }

func (r *redisRoundTrips) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func (r *redisRoundTrips) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		r.n.Add(1)
		return next(ctx, cmd)
	}
}

func (r *redisRoundTrips) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		r.n.Add(1)
		return next(ctx, cmds)
	}
}

// BenchmarkAuthenticatedRequest is the Redis cost of one request that passes the
// auth lockout, the key cache and the project rate limit while Redis is healthy.
func BenchmarkAuthenticatedRequest(b *testing.B) {
	// Request logs would be the most expensive part of what is measured.
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(previous) })
	client, err := pubsub.NewRedisClient("redis://"+miniredis.RunT(b).Addr(), "", nil, pubsub.RedisPoolOptions{PoolSize: 30})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = client.Close() })
	asInProduction(client)
	trips := &redisRoundTrips{}
	client.AddHook(trips)
	server := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:              "test-secret-value",
			JWTSigningKey:               testJWTSigningKey,
			DefaultAPIKeyRateLimit:      1 << 30,
			DefaultAPIKeyRateWindowSecs: 60,
			APIKeyCacheTTL:              time.Minute,
		},
		Store: &APIStoreMock{
			GetAPIKeyByHashFunc: func(context.Context, string) (*domain.APIKey, error) {
				return &domain.APIKey{ID: "key-1", ProjectID: "proj-1", Scopes: []string{domain.PermissionAll}}, nil
			},
			TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
			QueueStatsFunc: func(context.Context) (*store.QueueStats, error) {
				return &store.QueueStats{}, nil
			},
		},
		Queue:       &mockQueue{},
		RedisClient: client,
	})
	b.Cleanup(server.Close)
	header := "Bearer strait_" + strings.Repeat("ab", 32)
	trips.n.Store(0)

	b.ReportAllocs()
	for b.Loop() {
		request := httptest.NewRequestWithContext(b.Context(), http.MethodGet, "/v2/stats", nil)
		request.Header.Set("Authorization", header)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			b.Fatal(recorder.Code)
		}
	}
	b.ReportMetric(float64(trips.n.Load())/float64(b.N), "redis-roundtrips/op")
}
