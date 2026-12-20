//go:build integration

package rest

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/testutil"
	"strait/internal/testutil/tasks"
)

func redisConnectedClients(t *testing.T, ctx context.Context, client *redis.Client) int {
	t.Helper()
	info, err := client.Info(ctx, "clients").Result()
	require.NoError(t, err)
	for line := range strings.Lines(info) {
		if value, found := strings.CutPrefix(strings.TrimSpace(line), "connected_clients:"); found {
			n, err := strconv.Atoi(value)
			require.NoError(t, err)
			return n
		}
	}
	t.Fatal("redis reported no connected_clients")
	return 0
}

// TestIntegration_EVT268_ConnectionsDoNotGrowWithSubscribers holds 1000 live
// update clients and the subscriptions of 1000 worker streams on one node.
func TestIntegration_EVT268_ConnectionsDoNotGrowWithSubscribers(t *testing.T) {
	const clients, workers = 1000, 1000
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	t.Cleanup(cancel)

	testRedis, err := testutil.SetupFreshTestRedis(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { testRedis.Cleanup(context.Background()) })
	node, err := pubsub.NewRedisClient("redis://"+testRedis.Addr, "", nil, pubsub.RedisPoolOptions{PoolSize: 30})
	require.NoError(t, err)
	t.Cleanup(func() { _ = node.Close() })
	asInProduction(node)
	publisher := pubsub.NewRedisPublisher(node)
	t.Cleanup(func() { _ = publisher.Close() })

	server := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:        "test-secret-value",
			JWTSigningKey:         testJWTSigningKey,
			SSEMaxConns:           2 * clients,
			SSEMaxConnsPerProject: 2 * clients,
		},
		Store: &APIStoreMock{GetRunFunc: func(_ context.Context, id string) (*domain.JobRun, error) {
			return &domain.JobRun{ID: id, JobID: "job-1", ProjectID: "proj-1", Status: domain.RunStateRunning, Attempt: 1}, nil
		}},
		Queue:  &mockQueue{},
		PubSub: publisher,
	})
	closeOnCleanup(t, server)
	ts := httptest.NewServer(server)
	t.Cleanup(ts.Close)
	transport := &http.Transport{MaxIdleConns: clients, MaxIdleConnsPerHost: clients}
	t.Cleanup(transport.CloseIdleConnections)
	httpClient := &http.Client{Transport: transport}

	idleRedis := redisConnectedClients(t, ctx, testRedis.Client)
	idleGoroutines := runtime.NumGoroutine()

	streamCtx, closeStreams := context.WithCancel(ctx)
	var received atomic.Int64
	readers := tasks.New(t)
	t.Cleanup(func() {
		closeStreams()
		readers.Wait()
	})
	for i := range clients {
		request, err := http.NewRequestWithContext(streamCtx, http.MethodGet, fmt.Sprintf("%s/v2/runs/run-%d/stream", ts.URL, i), nil)
		require.NoError(t, err)
		request.Header.Set("X-Internal-Secret", "test-secret-value")
		request.Header.Set("X-Project-Id", "proj-1")
		response, err := httpClient.Do(request)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		readers.Go(func() {
			defer func() { _ = response.Body.Close() }()
			lines := bufio.NewScanner(response.Body)
			for lines.Scan() {
				if strings.HasPrefix(lines.Text(), "data: ") {
					received.Add(1)
					return
				}
			}
		})
	}
	for i := range workers {
		for _, channel := range []string{
			fmt.Sprintf("apikey:revoked:key-%d", i),
			fmt.Sprintf("apikey:expires:key-%d", i),
			fmt.Sprintf("worker:disconnect:proj-1:worker-%d", i),
		} {
			sub, err := publisher.Subscribe(streamCtx, channel)
			require.NoError(t, err)
			t.Cleanup(sub.Close)
		}
	}

	// Handlers subscribe after the response headers are sent.
	time.Sleep(2 * time.Second)
	loadedRedis := redisConnectedClients(t, ctx, testRedis.Client)
	loadedGoroutines := runtime.NumGoroutine()

	started := time.Now()
	for i := range clients {
		require.NoError(t, testRedis.Client.Publish(ctx, fmt.Sprintf("run:run-%d", i), `{"type":"status_change"}`).Err())
	}
	require.Eventually(t, func() bool { return received.Load() == clients }, 30*time.Second, 10*time.Millisecond,
		"EVT-268: only %d clients received their update", received.Load())

	t.Logf("EVT-268 %d SSE clients and %d worker streams: redis connected_clients %d -> %d, goroutines %d -> %d, one update each delivered in %s",
		clients, workers, idleRedis, loadedRedis, idleGoroutines, loadedGoroutines, time.Since(started))
	assert.LessOrEqual(t, loadedRedis-idleRedis, 40, "EVT-268: redis connections grew with subscribers")
}
