//go:build integration

package rest

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/testutil"
)

// TestSSEFanoutUnderLoad measures what the live activity stream delivers while a node holds
// many subscribers across many projects. It asserts nothing about speed and runs only when
// STRAIT_SSE_LOAD is set:
//
//	STRAIT_SSE_LOAD=1 go test -tags integration -run TestSSEFanoutUnderLoad -v ./internal/rest/
//
// STRAIT_SSE_LOAD_SUBS (default "1000,10000") are the subscriber counts, spread evenly over
// STRAIT_SSE_LOAD_PROJECTS (default 100) projects. Every project receives
// STRAIT_SSE_LOAD_EVENTS (default 5) events per second, published through Redis in the shape
// the outbox relay publishes. STRAIT_SSE_LOAD_SECONDS (default 10) is the measured window.
// STRAIT_SSE_LOAD_PROFILE names a file for the CPU profile of the window.
//
// The clients are raw sockets that read the stream, so the node pays for real writes.
// delivered_pct is deliveries over the number published times the subscribers of the project;
// the missing part was dropped by a full ring or a slow socket.
func TestSSEFanoutUnderLoad(t *testing.T) {
	if os.Getenv("STRAIT_SSE_LOAD") == "" {
		t.Skip("set STRAIT_SSE_LOAD=1 to measure")
	}
	subCounts := envInts(t, "STRAIT_SSE_LOAD_SUBS", []int{1000, 10000})
	projects := envInts(t, "STRAIT_SSE_LOAD_PROJECTS", []int{100})[0]
	perProject := envInts(t, "STRAIT_SSE_LOAD_EVENTS", []int{5})[0]
	seconds := envInts(t, "STRAIT_SSE_LOAD_SECONDS", []int{10})[0]
	burst := envInts(t, "STRAIT_SSE_LOAD_BURST", []int{1})[0]

	for _, subs := range subCounts {
		t.Run(fmt.Sprintf("subs=%d", subs), func(t *testing.T) {
			runSSEFanout(t, subs, projects, perProject, burst, time.Duration(seconds)*time.Second)
		})
	}
}

func envInts(t *testing.T, name string, def []int) []int {
	t.Helper()
	env := os.Getenv(name)
	if env == "" {
		return def
	}
	var out []int
	for part := range strings.SplitSeq(env, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		require.NoError(t, err, name)
		out = append(out, n)
	}
	return out
}

type sseFanoutClient struct {
	latencies []int32 // microseconds, one per delivery inside the window
	received  int
	conn      net.Conn
}

func runSSEFanout(t *testing.T, subs, projects, perProject, burst int, window time.Duration) {
	t.Helper()
	ctx := t.Context()
	redisEnv, err := testutil.SetupSharedTestRedis(ctx, "api-sse-fanout")
	require.NoError(t, err)
	t.Cleanup(func() { redisEnv.Cleanup(context.Background()) })

	nodeClient := redis.NewClient(redisEnv.Options())
	t.Cleanup(func() { _ = nodeClient.Close() })
	nodePubSub := pubsub.NewRedisPublisher(nodeClient)
	t.Cleanup(func() { _ = nodePubSub.Close() })
	publishClient := redis.NewClient(redisEnv.Options())
	t.Cleanup(func() { _ = publishClient.Close() })
	publisher := pubsub.NewRedisPublisher(publishClient)

	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:        "test-secret-value",
			JWTSigningKey:         testJWTSigningKey,
			MaxBulkTriggerItems:   500,
			SSEMaxConns:           int64(subs) * 2,
			SSEMaxConnsPerProject: int64(subs),
			SSEKeepaliveInterval:  time.Minute,
			SSEMaxConnDuration:    time.Hour,
			SSEWriteTimeout:       10 * time.Second,
		},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: nodePubSub,
	})
	t.Cleanup(srv.Close)

	ts := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		projectID := strings.TrimPrefix(r.URL.Path, "/")
		rctx := chi.NewRouteContext()
		rctx.URLParams.Add("project_id", projectID)
		reqCtx := context.WithValue(r.Context(), chi.RouteCtxKey, rctx)
		reqCtx = context.WithValue(reqCtx, ctxProjectIDKey, projectID)
		srv.handleProjectActivityStream(w, r.WithContext(reqCtx))
	}))
	ts.Config.ReadHeaderTimeout = 30 * time.Second
	ts.Start()

	projectIDs := make([]string, projects)
	for i := range projectIDs {
		projectIDs[i] = fmt.Sprintf("proj-%03d", i)
	}

	var baseline runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&baseline)

	// Connect every subscriber and read until the response head, which the node sends
	// before it subscribes.
	clients := make([]*sseFanoutClient, subs)
	var connectWG sync.WaitGroup
	sem := make(chan struct{}, 64)
	var connectErrs atomic.Int64
	for i := range clients {
		clients[i] = &sseFanoutClient{}
		connectWG.Add(1)
		sem <- struct{}{}
		go func(c *sseFanoutClient, project string) {
			defer connectWG.Done()
			defer func() { <-sem }()
			conn, err := net.DialTimeout("tcp", ts.Listener.Addr().String(), 10*time.Second)
			if err != nil {
				connectErrs.Add(1)
				return
			}
			c.conn = conn
			_, err = fmt.Fprintf(conn, "GET /%s HTTP/1.1\r\nHost: node\r\nAccept: text/event-stream\r\n\r\n", project)
			if err != nil {
				connectErrs.Add(1)
			}
		}(clients[i], projectIDs[i%projects])
	}
	connectWG.Wait()
	require.Zero(t, connectErrs.Load(), "connect errors")

	// The window is set by the publisher; a delivery counts when its event was sent inside it.
	var windowStart, windowEnd atomic.Int64
	var readers sync.WaitGroup
	for _, c := range clients {
		readers.Add(1)
		go func(c *sseFanoutClient) {
			defer readers.Done()
			reader := bufio.NewReaderSize(c.conn, 4096)
			needle := []byte(`"sent_ns":`)
			for {
				line, err := reader.ReadSlice('\n')
				if err != nil && !errors.Is(err, bufio.ErrBufferFull) {
					return
				}
				_, after, ok := bytes.Cut(line, needle)
				if !ok {
					continue
				}
				rest := after
				before0, _, ok0 := bytes.Cut(rest, []byte{','})
				if !ok0 {
					continue
				}
				sent, perr := strconv.ParseInt(string(before0), 10, 64)
				if perr != nil || sent < windowStart.Load() || sent > windowEnd.Load() {
					continue
				}
				c.received++
				c.latencies = append(c.latencies, int32((time.Now().UnixNano()-sent)/1000))
			}
		}(c)
	}

	// Let every handler finish subscribing before the first event counts.
	time.Sleep(3 * time.Second)
	srv.sseConns.mu.Lock()
	streams := srv.sseConns.total
	srv.sseConns.mu.Unlock()
	require.Equal(t, int64(subs), streams, "every subscriber holds a stream")
	var held runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&held)

	pad := strings.Repeat("x", 300)
	var seq atomic.Int64
	var publishErr atomic.Value
	publish := func(until time.Time) (published int) {
		// A burst is what one relay batch puts on a project at once.
		tick := time.NewTicker(time.Duration(burst) * time.Second / time.Duration(perProject))
		defer tick.Stop()
		perTick := burst
		for now := range tick.C {
			if now.After(until) {
				return published
			}
			var batch []pubsub.PubSubMessage
			for _, p := range projectIDs {
				for range perTick {
					n := seq.Add(1)
					sent := time.Now().UnixNano()
					data := fmt.Sprintf(
						`{"id":"evt-%d","seq":%d,"topic":"run.updated","table":"runs","aggregate_id":"run-%d","action":"update","record":{"sent_ns":%d,"status":"executing","pad":"%s"},"timestamp":"2026-01-01T00:00:00Z"}`,
						n, n, n, sent, pad)
					batch = append(batch, pubsub.PubSubMessage{
						Channel: domain.RealtimeChannel(p, domain.RealtimeRuns),
						Data:    []byte(data),
					})
				}
			}
			if err := publisher.PublishBatch(ctx, batch); err != nil {
				publishErr.Store(err)
				return published
			}
			if now.UnixNano() >= windowStart.Load() && now.UnixNano() <= windowEnd.Load() {
				published += len(batch)
			}
		}
		return published
	}

	// Warm up for 2 seconds, then measure.
	warm := time.Now().Add(2 * time.Second)
	start := warm.UnixNano()
	windowStart.Store(start)
	windowEnd.Store(warm.Add(window).UnixNano())
	var cpuBefore, cpuAfter syscall.Rusage
	var profile *os.File
	if path := os.Getenv("STRAIT_SSE_LOAD_PROFILE"); path != "" {
		profile, err = os.Create(path)
		require.NoError(t, err)
	}
	go func() {
		time.Sleep(time.Until(warm))
		_ = syscall.Getrusage(syscall.RUSAGE_SELF, &cpuBefore)
		if profile != nil {
			_ = pprof.StartCPUProfile(profile)
		}
	}()
	published := publish(warm.Add(window))
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &cpuAfter)
	if profile != nil {
		pprof.StopCPUProfile()
		_ = profile.Close()
	}
	// Stragglers still in a ring or a socket buffer.
	time.Sleep(3 * time.Second)

	srv.endStreams()
	for _, c := range clients {
		_ = c.conn.Close()
	}
	readers.Wait()
	ts.Close()

	if err, failed := publishErr.Load().(error); failed {
		require.NoError(t, err, "the run is void: the publisher stopped")
	}

	var all []int32
	delivered := 0
	for _, c := range clients {
		delivered += c.received
		all = append(all, c.latencies...)
	}
	slices.Sort(all)
	pct := func(q float64) float64 {
		if len(all) == 0 {
			return -1
		}
		return float64(all[min(int(float64(len(all))*q), len(all)-1)]) / 1000
	}
	expected := float64(published) * float64(subs) / float64(projects)
	cpu := func(r syscall.Rusage) float64 {
		return float64(r.Utime.Sec+r.Stime.Sec) + float64(r.Utime.Usec+r.Stime.Usec)/1e6
	}
	cores := (cpu(cpuAfter) - cpu(cpuBefore)) / window.Seconds()
	// The process holds both ends of every stream, so this is an upper bound on what the
	// serving side keeps for one: the client's buffer and goroutine are in it.
	t.Logf("FANOUT_MEMORY subs=%d heap_mb=%.1f stack_mb=%.1f goroutines=%d bytes_per_stream=%.0f",
		subs, float64(held.HeapInuse)/(1<<20), float64(held.StackInuse)/(1<<20), runtime.NumGoroutine(),
		float64(held.HeapInuse+held.StackInuse-baseline.HeapInuse-baseline.StackInuse)/float64(subs))
	t.Logf("FANOUT subs=%d projects=%d burst=%d events_per_project_s=%d published=%d delivered=%d delivered_per_s=%.0f delivered_pct=%.1f p50_ms=%.1f p99_ms=%.1f max_ms=%.1f cpu_cores=%.2f",
		subs, projects, burst, perProject, published, delivered, float64(delivered)/window.Seconds(),
		100*float64(delivered)/max(expected, 1), pct(0.5), pct(0.99), pct(1), cores)
}
