//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/pubsub"
)

const secScopeKey = "strait_" + "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

// newSecScopeServer returns a sweep server whose API key belongs to tenant B.
func newSecScopeServer(t *testing.T) (*Server, *secSweepStore) {
	t.Helper()
	srv, st := newSecSweepServer(t)
	keyHash := hashAPIKey(secScopeKey)
	st.GetAPIKeyByHashFunc = func(_ context.Context, hash string) (*domain.APIKey, error) {
		if hash != keyHash {
			return nil, nil
		}
		return &domain.APIKey{ID: "key-b", ProjectID: secSweepCaller, Name: "b", KeyHash: keyHash, KeyPrefix: "strait_0123", CreatedAt: time.Now(), Scopes: []string{domain.PermissionAll}}, nil
	}
	st.TouchAPIKeyLastUsedFunc = func(context.Context, string) error { return nil }
	return srv, st
}

func secScopeRequest(method, path, body string) *http.Request {
	r := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(body))
	r.Header.Set("Authorization", "Bearer "+secScopeKey)
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Project-Id", secSweepOwner)
	return r
}

func secScopeNamesOwner(calls []secSweepCall, from int) []secSweepCall {
	var out []secSweepCall
	for _, c := range calls[from:] {
		if slices.Contains(c.Args, secSweepOwner) {
			out = append(out, c)
		}
	}
	return out
}

func TestSecurityProjectScope(t *testing.T) {
	t.Parallel()

	t.Run("SEC-006 the key's project wins over the project header and query", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecScopeServer(t)

		start := st.callCount()
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, secScopeRequest(http.MethodGet, "/v2/jobs/?project_id="+secSweepOwner, ""))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		st.mu.Lock()
		defer st.mu.Unlock()
		var listed bool
		for _, c := range st.calls[start:] {
			if c.Method == "ListJobs" {
				listed = true
				assert.Contains(t, c.Args, secSweepCaller, "the list must be scoped to the key's project")
			}
		}
		assert.True(t, listed, "the jobs list must reach the store")
		assert.Empty(t, secScopeNamesOwner(st.calls, start), "no store call may carry the header project")
		assert.NotContains(t, w.Body.String(), secSweepCanary)
	})

	t.Run("SEC-006 no route reads or writes the header project", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecScopeServer(t)
		bodies := newSecSweepBodies(t, srv)
		bodies.projectValue = secSweepOwner
		bodies.foreignIDs = true

		n := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if strings.Contains(rt.Route, "stream") || strings.Contains(rt.Route, "{") && strings.Contains(strings.ToLower(rt.Route), "project") {
				continue
			}
			path, hasParam := secSweepPath(rt.Route)
			path += "?project_id=" + secSweepOwner
			start := st.callCount()
			w := httptest.NewRecorder()
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			srv.ServeHTTP(w, secScopeRequest(rt.Method, path, bodies.forRoute(rt.Method, rt.Route)).WithContext(ctx))
			cancel()
			n++

			assert.NotContains(t, w.Body.String(), secSweepCanary, "%s leaked tenant A data", secSweepName(rt))
			for _, c := range secScopeNamesOwner(st.calls, start) {
				// A path id is "res-..." and never the owner project, so a
				// call naming the owner came from the header or the query.
				if hasParam && !strings.Contains(strings.Join(c.Args, " "), secSweepOwner) {
					continue
				}
				assert.Failf(t, "header project reached the store", "%s called %s with the header project", secSweepName(rt), c.Method)
			}
		}
		assert.Greater(t, n, 180)
	})

	t.Run("SEC-006 a project in the path that is not the key's is refused", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecScopeServer(t)
		n := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if !strings.Contains(strings.ToLower(rt.Route), "{projectid}") && !strings.HasPrefix(rt.Route, "/v2/projects/{project_id}") {
				continue
			}
			if strings.Contains(rt.Route, "stream") {
				continue
			}
			path, _ := secSweepPath(rt.Route)
			start := st.callCount()
			w := httptest.NewRecorder()
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			srv.ServeHTTP(w, secScopeRequest(rt.Method, path, "{}").WithContext(ctx))
			cancel()
			n++

			assert.GreaterOrEqual(t, w.Code, 400, "%s served another project's path: %s", secSweepName(rt), w.Body.String())
			assert.Empty(t, st.mutationsSince(start), "%s changed another project", secSweepName(rt))
		}
		assert.Positive(t, n)
	})
}

func TestSecurityBulkRequests(t *testing.T) {
	t.Parallel()

	t.Run("SEC-009 a bulk request that mixes tenants' ids processes only the caller's", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecSweepServerWithEngine(t, func(id string) bool { return strings.HasPrefix(id, "own-") })
		st.ownerOf = func(id string) string {
			if strings.HasPrefix(id, "own-") {
				return secSweepCaller
			}
			return secSweepOwner
		}
		bodies := newSecSweepBodies(t, srv)
		bodies.mixedIDs = true

		ownProcessed := map[string]bool{}
		n := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodPost || (!strings.Contains(rt.Route, "bulk") && !strings.Contains(rt.Route, "batch")) {
				continue
			}
			body := bodies.forRoute(rt.Method, rt.Route)
			if !strings.Contains(body, secSweepForeign) {
				continue
			}
			path, _ := secSweepPath(rt.Route)
			start := st.callCount()
			w := httptest.NewRecorder()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			srv.ServeHTTP(w, secSweepRequest(rt.Method, path, secSweepCaller, body).WithContext(ctx))
			cancel()
			n++

			assert.NotContains(t, w.Body.String(), secSweepCanary, "%s disclosed a foreign row", secSweepName(rt))
			for _, c := range st.mutationsSince(start) {
				assert.NotContains(t, c.Args, secSweepForeign, "%s changed a foreign id through %s", secSweepName(rt), c.Method)
				if slices.Contains(c.Args, secSweepOwn) {
					ownProcessed[secSweepName(rt)] = true
				}
			}
		}
		assert.GreaterOrEqual(t, n, 4, "the sweep must find the bulk routes that take id lists")
		assert.GreaterOrEqual(t, len(ownProcessed), 1, "the caller's own ids must still be processed: %v", ownProcessed)
	})
}

func TestSecurityRealtimeStreams(t *testing.T) {
	t.Parallel()

	t.Run("SEC-008 a stream of another tenant's run or project is refused and subscribes to nothing", func(t *testing.T) {
		t.Parallel()

		var subscribed []string
		var mu sync.Mutex
		pub := &mockPublisher{subscribeFn: func(_ context.Context, channel string) (*pubsub.Subscription, error) {
			mu.Lock()
			subscribed = append(subscribed, channel)
			mu.Unlock()
			return nil, errors.New("subscription refused by the test")
		}}

		st := newSecSweepStore()
		cfg := &config.Config{InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey}
		srv := NewServer(ServerDeps{Config: cfg, Store: st, Queue: &mockQueue{}, PubSub: pub})
		closeOnCleanup(t, srv)

		tokenOut, err := srv.handleCreateSSEToken(
			context.WithValue(context.WithValue(context.Background(), ctxProjectIDKey, secSweepCaller), ctxScopesKey, []string{domain.PermissionAll}),
			&CreateSSETokenInput{},
		)
		require.NoError(t, err)
		sseToken := tokenOut.Body.Token

		paths := []string{
			"/v2/runs/run-of-a/stream",
			"/v2/runs/run-of-a/log-stream",
			"/v2/runs/run-of-a/chunk-stream",
			"/v2/waits/event-of-a/stream",
		}
		for _, path := range paths {
			for _, auth := range []string{"secret", "sse-token"} {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				var req *http.Request
				if auth == "secret" {
					req = authedProjectRequest(http.MethodGet, path, "", secSweepCaller)
				} else {
					req = httptest.NewRequestWithContext(t.Context(), http.MethodGet, path+"?token="+sseToken, nil)
				}
				w := httptest.NewRecorder()
				srv.ServeHTTP(w, req.WithContext(ctx))
				cancel()

				assert.GreaterOrEqual(t, w.Code, 400, "%s via %s was served: %s", path, auth, w.Body.String())
				assert.NotEqual(t, http.StatusOK, w.Code, "%s via %s opened a stream", path, auth)
				assert.NotContains(t, w.Body.String(), "event:", "%s via %s sent an event", path, auth)
				assert.NotContains(t, w.Body.String(), secSweepCanary, "%s via %s leaked data", path, auth)
			}
		}

		// The activity stream names no project: it is always the caller's own.
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		srv.ServeHTTP(httptest.NewRecorder(),
			authedProjectRequest(http.MethodGet, "/v2/activity/stream?project_id="+secSweepOwner, "", secSweepCaller).WithContext(ctx))

		mu.Lock()
		defer mu.Unlock()
		assert.NotEmpty(t, subscribed, "the activity stream of the caller must subscribe")
		for _, channel := range subscribed {
			assert.NotContains(t, channel, "run-of-a", "a foreign run channel was subscribed")
			assert.NotContains(t, channel, secSweepOwner, "tenant A's project channel was subscribed")
		}
	})
}

func newSecCacheServer(t *testing.T) (*Server, *secSweepStore) {
	t.Helper()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })

	st := newSecSweepStore()
	st.GetJobFunc = func(_ context.Context, id string) (*domain.Job, error) {
		j := testEnabledJob(id)
		j.ProjectID = secSweepOwner
		return j, nil
	}
	cfg := &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
		JobCacheTTL:         time.Minute,
		JobDepsCacheTTL:     time.Minute,
		APIKeyCacheTTL:      time.Minute,
	}
	srv := NewServer(ServerDeps{
		Config:      cfg,
		Store:       st,
		Queue:       &mockQueue{enqueueFn: func(context.Context, *domain.JobRun) error { return nil }},
		PubSub:      &mockPublisher{},
		RedisClient: rdb,
	})
	closeOnCleanup(t, srv)
	return srv, st
}

func TestSecurityCachedResponses(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name, method, path, body string
	}{
		{"job cache", http.MethodPost, "/v2/jobs/job-cached/trigger", `{}`},
		{"job dependency cache", http.MethodGet, "/v2/jobs/job-cached/dependencies", ""},
		{"run status read model", http.MethodGet, "/v2/runs/run-cached", ""},
		{"job read", http.MethodGet, "/v2/jobs/job-cached", ""},
	}
	for _, tc := range cases {
		t.Run("SEC-010 "+tc.name+" does not serve tenant A's entry to tenant B", func(t *testing.T) {
			t.Parallel()

			srv, _ := newSecCacheServer(t)

			owner := httptest.NewRecorder()
			srv.ServeHTTP(owner, authedProjectRequest(tc.method, tc.path, tc.body, secSweepOwner))
			require.Less(t, owner.Code, 300, "the owner must warm the cache: %s", owner.Body.String())

			again := httptest.NewRecorder()
			srv.ServeHTTP(again, authedProjectRequest(tc.method, tc.path, tc.body, secSweepOwner))
			require.Less(t, again.Code, 300, "the owner is served from the cache: %s", again.Body.String())

			other := httptest.NewRecorder()
			srv.ServeHTTP(other, authedProjectRequest(tc.method, tc.path, tc.body, secSweepCaller))
			assert.Equal(t, http.StatusNotFound, other.Code, "tenant B must not hit tenant A's cached entry: %s", other.Body.String())
			assert.NotContains(t, other.Body.String(), secSweepCanary)
			assert.NotContains(t, other.Body.String(), secSweepOwner)
		})
	}

	t.Run("SEC-010 the permission cache key carries the project", func(t *testing.T) {
		t.Parallel()

		srv, _ := newSecCacheServer(t)
		srv.permCache.Set(secSweepOwner, "user-1", []string{domain.PermissionAll})

		got, ok := srv.permCache.Get(secSweepOwner, "user-1")
		require.True(t, ok)
		assert.Equal(t, []string{domain.PermissionAll}, got)

		_, ok = srv.permCache.Get(secSweepCaller, "user-1")
		assert.False(t, ok, "the same user in another project must not reuse the entry")
	})
}

func TestSecuritySearchAndLogScope(t *testing.T) {
	t.Parallel()

	t.Run("SEC-014 search filters and log queries stay inside the caller's project", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecScopeServer(t)
		filters := "?project_id=" + secSweepOwner +
			"&payload_contains=needle" +
			"&tag_key=owner&tag_value=filter" +
			"&actor_id=filter" +
			"&resource_type=job&resource_id=filter" +
			"&limit=5"

		n := 0
		for _, rt := range secSweepRoutes(t, srv) {
			if rt.Method != http.MethodGet || strings.Contains(rt.Route, "stream") || strings.Contains(strings.ToLower(rt.Route), "{projectid}") || strings.Contains(rt.Route, "{organization_id}") {
				continue
			}
			path, hasParam := secSweepPath(rt.Route)
			start := st.callCount()
			w := httptest.NewRecorder()
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			srv.ServeHTTP(w, secScopeRequest(http.MethodGet, path+filters, "").WithContext(ctx))
			cancel()
			n++

			assert.NotContains(t, w.Body.String(), secSweepCanary, "%s returned tenant A rows", secSweepName(rt))
			if !hasParam {
				for _, c := range secScopeNamesOwner(st.calls, start) {
					assert.Failf(t, "filter widened the project", "%s called %s with tenant A's project", secSweepName(rt), c.Method)
				}
			}
		}
		assert.Greater(t, n, 100)
	})

	t.Run("SEC-014 the run list passes the caller's project with every filter", func(t *testing.T) {
		t.Parallel()

		srv, st := newSecScopeServer(t)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, secScopeRequest(http.MethodGet, "/v2/runs/?payload_contains=%7B%22k%22%3A1%7D&tag_key=a&tag_value=b&project_id="+secSweepOwner, ""))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		st.mu.Lock()
		defer st.mu.Unlock()
		var seen bool
		for _, c := range st.calls {
			if c.Method == "ListRunsByProject" {
				seen = true
				assert.Contains(t, c.Args, secSweepCaller)
				assert.NotContains(t, c.Args, secSweepOwner)
			}
		}
		assert.True(t, seen)
	})
}
