//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/apikeycache"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/pubsub"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

// trip is one round trip to Redis: the names and keys of its commands in order.
type trip []string

// tripLog records the round trips a client makes, apart from the handshake of a
// new connection.
type tripLog struct {
	mu    sync.Mutex
	trips []trip
	// failNextPipeline makes the next pipeline fail before it reaches Redis, and failPipelineOf the
	// next one with this command.
	failNextPipeline atomic.Bool
	failPipelineOf   atomic.Pointer[string]
}

func (l *tripLog) DialHook(next redis.DialHook) redis.DialHook {
	return func(ctx context.Context, network, addr string) (net.Conn, error) { return next(ctx, network, addr) }
}

func describe(cmds ...redis.Cmder) trip {
	var out trip
	for _, c := range cmds {
		args := c.Args()
		switch c.Name() {
		case "hello", "client", "auth", "select":
			continue
		case "evalsha", "eval":
			out = append(out, "evalsha")
		default:
			parts := make([]string, 0, 2)
			for _, a := range args[:min(2, len(args))] {
				parts = append(parts, toString(a))
			}
			out = append(out, strings.Join(parts, " "))
		}
	}
	return out
}

func toString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func (l *tripLog) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if t := describe(cmd); len(t) > 0 {
			l.mu.Lock()
			l.trips = append(l.trips, t)
			l.mu.Unlock()
		}
		return next(ctx, cmd)
	}
}

func (l *tripLog) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if t := describe(cmds...); len(t) > 0 {
			l.mu.Lock()
			l.trips = append(l.trips, t)
			l.mu.Unlock()
			if l.failNextPipeline.CompareAndSwap(true, false) {
				return net.ErrClosed
			}
			if of := l.failPipelineOf.Load(); of != nil && slices.Contains(t, *of) && l.failPipelineOf.CompareAndSwap(of, nil) {
				return net.ErrClosed
			}
		}
		return next(ctx, cmds)
	}
}

func (l *tripLog) reset() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.trips = nil
}

// requests returns the trips apart from rate leases, which are not part of what
// a request needs to authenticate.
func (l *tripLog) requests() []trip {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []trip
	for _, t := range l.trips {
		if len(t) == 1 && t[0] == "evalsha" {
			continue
		}
		out = append(out, slices.Clone(t))
	}
	return out
}

type hintProject struct {
	id    string
	limit int
	key   *domain.APIKey
	raw   string
	hash  string
}

type hintFixture struct {
	t        *testing.T
	server   *Server
	client   *redis.Client
	log      *tripLog
	store    *APIStoreMock
	projects map[string]*hintProject
	mu       sync.Mutex
	quotaFor map[string]int
	keyFor   map[string]int
}

func newHintProject(id string, limit int, rawByte string) *hintProject {
	raw := "strait_" + strings.Repeat(rawByte, 64)
	return &hintProject{
		id:    id,
		limit: limit,
		raw:   raw,
		hash:  crypto.HashAPIKey(raw),
		key: &domain.APIKey{
			ID:        "key-" + id,
			ProjectID: id,
			KeyHash:   crypto.HashAPIKey(raw),
			Scopes:    []string{domain.PermissionAll},
			CreatedAt: time.Now().Add(-time.Hour),
		},
	}
}

// newHintFixture is a server with Redis as in production, whose keys belong to
// projects with different request limits, so a limit seen in a response says
// which project's quota was applied.
func newHintFixture(t *testing.T, projects ...*hintProject) *hintFixture {
	t.Helper()
	client, err := pubsub.NewRedisClient("redis://"+miniredis.RunT(t).Addr(), "", nil, pubsub.RedisPoolOptions{PoolSize: 8})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	// These tests count round trips, so a call that misses the production deadline on a busy machine
	// must not turn into a second read.
	asInProductionUnhurried(client)
	log := &tripLog{}
	client.AddHook(log)

	f := &hintFixture{
		t:        t,
		client:   client,
		log:      log,
		projects: map[string]*hintProject{},
		quotaFor: map[string]int{},
		keyFor:   map[string]int{},
	}
	for _, p := range projects {
		f.projects[p.id] = p
	}
	f.store = &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, hash string) (*domain.APIKey, error) {
			f.mu.Lock()
			f.keyFor[hash]++
			f.mu.Unlock()
			for _, p := range f.projects {
				if p.hash == hash {
					return apikeycache.Clone(p.key), nil
				}
			}
			return nil, store.ErrAPIKeyNotFound
		},
		TouchAPIKeyLastUsedFunc: func(context.Context, string) error { return nil },
		QueueStatsFunc:          func(context.Context) (*store.QueueStats, error) { return &store.QueueStats{}, nil },
		GetProjectQuotaFunc: func(_ context.Context, scope store.ProjectScope) (*store.ProjectQuota, error) {
			id := scope.ProjectID()
			f.mu.Lock()
			f.quotaFor[id]++
			f.mu.Unlock()
			p, ok := f.projects[id]
			if !ok {
				return nil, nil
			}
			return &store.ProjectQuota{ProjectID: id, RateLimitRequests: p.limit, RateLimitWindowSecs: 60, CacheVersion: 1}, nil
		},
	}
	f.server = NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:       "test-secret-value",
			JWTSigningKey:        testJWTSigningKey,
			APIKeyCacheTTL:       time.Minute,
			ProjectQuotaCacheTTL: time.Minute,
		},
		Store:       f.store,
		Queue:       &mockQueue{},
		RedisClient: client,
	})
	closeOnCleanup(t, f.server)
	return f
}

func (f *hintFixture) get(raw string) *httptest.ResponseRecorder {
	f.t.Helper()
	return f.getFrom(raw, "")
}

func (f *hintFixture) getFrom(raw, remote string) *httptest.ResponseRecorder {
	f.t.Helper()
	request := httptest.NewRequestWithContext(context.Background(), http.MethodGet, "/v2/stats", nil)
	request.Header.Set("Authorization", "Bearer "+raw)
	if remote != "" {
		request.RemoteAddr = remote
	}
	recorder := httptest.NewRecorder()
	f.server.ServeHTTP(recorder, request)
	return recorder
}

func (f *hintFixture) quotaLoads(project string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.quotaFor[project]
}

func keyEntry(hash string) string { return "get strait:cache:authn_keys:" + hash }

func quotaEntry(project string) string { return "get strait:cache:quota:" + project }

func limitOf(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	return rec.Header().Get("X-Ratelimit-Limit")
}

// One request that Redis answers costs one round trip once the process knows
// which project the key belongs to.
func TestAuthHint_OneRoundTrip(t *testing.T) {
	t.Parallel()

	t.Run("AUTHHINT-6 a known key reads the lockout, the key and the quota in one pipeline", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)

		first := f.get(a.raw)
		require.Equal(t, http.StatusOK, first.Code, first.Body.String())
		require.Equal(t, "7", limitOf(t, first))

		f.log.reset()
		second := f.get(a.raw)
		require.Equal(t, http.StatusOK, second.Code, second.Body.String())
		assert.Equal(t, "7", limitOf(t, second), "the quota of the key's own project applies")

		trips := f.log.requests()
		require.Len(t, trips, 1, "trips: %v", trips)
		require.Len(t, trips[0], 4, "trips: %v", trips)
		assert.True(t, strings.HasPrefix(trips[0][0], "pttl ") && strings.Contains(trips[0][0], "auth:block:"), "%v", trips[0])
		assert.True(t, strings.HasPrefix(trips[0][1], "get ") && strings.Contains(trips[0][1], "auth:fail:"), "%v", trips[0])
		assert.Equal(t, keyEntry(a.hash), trips[0][2])
		assert.Equal(t, quotaEntry(a.id), trips[0][3])
	})

	t.Run("AUTHHINT-7 a key the process has not seen reads the lockout and the key together, then the quota", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)

		f.log.reset()
		first := f.get(a.raw)
		require.Equal(t, http.StatusOK, first.Code, first.Body.String())
		assert.Equal(t, "7", limitOf(t, first))

		trips := f.log.requests()
		require.NotEmpty(t, trips)
		assert.Len(t, trips[0], 3, "the first pipeline holds the lockout and the key: %v", trips)
		assert.Equal(t, keyEntry(a.hash), trips[0][2])
		assert.NotContains(t, trips[0], quotaEntry(a.id), "no project is guessed for a key not seen before")

		project, ok := f.server.apiKeyCache.hints.get(a.hash)
		require.True(t, ok, "the project of a key that authenticated is remembered")
		assert.Equal(t, a.id, project)
	})
}

// A guess about the project is only a guess: the key row says which project a
// request is for, and a wrong guess changes nothing the request sees.
func TestAuthHint_WrongGuessNeverApplies(t *testing.T) {
	t.Parallel()

	t.Run("AUTHHINT-8 a hint naming another project neither applies nor reveals that project's quota", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		b := newHintProject("proj-b", 3, "b")
		f := newHintFixture(t, a, b)

		// Both projects have a quota in the shared cache, the one a wrong guess
		// would read.
		require.Equal(t, http.StatusOK, f.get(b.raw).Code)
		require.Equal(t, http.StatusOK, f.get(a.raw).Code)
		loadsOfB := f.quotaLoads(b.id)

		f.server.apiKeyCache.hints.set(a.hash, b.id)
		f.log.reset()
		rec := f.get(a.raw)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, "7", limitOf(t, rec), "the limit is the key's project's, not the guessed project's")
		assert.NotContains(t, rec.Body.String(), b.id)
		for name, values := range rec.Header() {
			for _, v := range values {
				assert.NotContains(t, v, b.id, "header %s", name)
			}
		}

		trips := f.log.requests()
		require.GreaterOrEqual(t, len(trips), 2, "the quota of the key's own project is read the normal way: %v", trips)
		assert.Contains(t, trips[0], quotaEntry(b.id), "the guess was read speculatively")
		assert.Contains(t, trips[1], quotaEntry(a.id), "and dropped for the read of the real project")
		assert.Equal(t, loadsOfB, f.quotaLoads(b.id), "a guess never loads another project's quota from the store")

		project, ok := f.server.apiKeyCache.hints.get(a.hash)
		require.True(t, ok)
		assert.Equal(t, a.id, project, "the hint is corrected by the key row")

		f.log.reset()
		again := f.get(a.raw)
		assert.Equal(t, "7", limitOf(t, again))
		assert.Len(t, f.log.requests(), 1, "the corrected hint is one round trip again")
	})

	t.Run("AUTHHINT-9 a hint naming a project with no quota applies the real project's quota", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)
		require.Equal(t, http.StatusOK, f.get(a.raw).Code)

		f.server.apiKeyCache.hints.set(a.hash, "proj-that-does-not-exist")
		rec := f.get(a.raw)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, "7", limitOf(t, rec))
		assert.Zero(t, f.quotaLoads("proj-that-does-not-exist"), "a made-up project is never loaded")
	})

	t.Run("AUTHHINT-10 two callers with each other's guess keep their own quota", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7000, "a")
		b := newHintProject("proj-b", 3000, "b")
		f := newHintFixture(t, a, b)
		require.Equal(t, http.StatusOK, f.get(a.raw).Code)
		require.Equal(t, http.StatusOK, f.get(b.raw).Code)
		f.server.apiKeyCache.hints.set(a.hash, b.id)
		f.server.apiKeyCache.hints.set(b.hash, a.id)

		var wg sync.WaitGroup
		got := make([]string, 40)
		for i := range got {
			wg.Go(func() {
				raw, want := a.raw, "7000"
				if i%2 == 1 {
					raw, want = b.raw, "3000"
				}
				rec := f.get(raw)
				if rec.Code == http.StatusOK && limitOf(t, rec) == want {
					got[i] = "ok"
				} else {
					got[i] = "wrong " + strconv.Itoa(rec.Code) + " " + limitOf(t, rec) + " want " + want
				}
			})
		}
		wg.Wait()
		for i, g := range got {
			assert.Equal(t, "ok", g, "request %d", i)
		}
	})
}

// quota_cache.go: what a request carries into the quota read.
func TestAuthHint_QuotaCacheUsesOnlyItsOwnProject(t *testing.T) {
	t.Parallel()

	t.Run("AUTHHINT-11 a read queued for one project never answers another", func(t *testing.T) {
		t.Parallel()

		client, err := pubsub.NewRedisClient("redis://"+miniredis.RunT(t).Addr(), "", nil, pubsub.RedisPoolOptions{PoolSize: 4})
		require.NoError(t, err)
		t.Cleanup(func() { _ = client.Close() })
		loads := map[string]int{}
		var mu sync.Mutex
		cache := newQuotaCache(time.Minute, func(_ context.Context, id string) (*store.ProjectQuota, error) {
			mu.Lock()
			loads[id]++
			mu.Unlock()
			return &store.ProjectQuota{ProjectID: id, RateLimitRequests: map[string]int{"proj-a": 7, "proj-b": 3}[id], RateLimitWindowSecs: 60}, nil
		}, apiCacheDeps{Redis: client})
		t.Cleanup(cache.Stop)
		_, err = cache.Get(t.Context(), "proj-a")
		require.NoError(t, err)
		_, err = cache.Get(t.Context(), "proj-b")
		require.NoError(t, err)

		pipe := client.Pipeline()
		readB := cache.QueueGet(t.Context(), pipe, "proj-b")
		_, err = pipe.Exec(t.Context())
		require.NoError(t, err)
		ctx := withQuotaPrefetch(t.Context(), "proj-b", readB)

		quotaA, err := cache.Get(ctx, "proj-a")
		require.NoError(t, err)
		require.NotNil(t, quotaA)
		assert.Equal(t, 7, quotaA.RateLimitRequests, "a read queued for proj-b does not answer proj-a")

		quotaB, err := cache.Get(ctx, "proj-b")
		require.NoError(t, err)
		require.NotNil(t, quotaB)
		assert.Equal(t, 3, quotaB.RateLimitRequests)
		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, map[string]int{"proj-a": 1, "proj-b": 1}, loads, "the prefetch loaded nothing")
	})
}

// Revocation and the other ways a key stops being served.
func TestAuthHint_KeyStatesWinOverTheGuess(t *testing.T) {
	t.Parallel()

	t.Run("AUTHHINT-12 a key revoked here is refused at once and its hint is gone", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)
		require.Equal(t, http.StatusOK, f.get(a.raw).Code)
		_, known := f.server.apiKeyCache.hints.get(a.hash)
		require.True(t, known)

		revokedAt := time.Now()
		a.key.RevokedAt, a.key.CacheVersion = &revokedAt, revokedAt.UnixNano()
		require.NoError(t, f.server.apiKeyCache.InvalidateWithVersion(t.Context(), a.hash, a.key.CacheVersion))

		_, known = f.server.apiKeyCache.hints.get(a.hash)
		assert.False(t, known, "revoking a key drops what the process guessed for it")
		rec := f.get(a.raw)
		assert.Equal(t, http.StatusUnauthorized, rec.Code, rec.Body.String())
		assert.Empty(t, limitOf(t, rec), "the quota read for the guess is never applied to a refused key")
	})

	t.Run("AUTHHINT-13 a key revoked by another replica is refused though this one still holds its hint", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)
		require.Equal(t, http.StatusOK, f.get(a.raw).Code)

		revokedAt := time.Now()
		a.key.RevokedAt, a.key.CacheVersion = &revokedAt, revokedAt.UnixNano()
		other := newAPIKeyCache(time.Minute, apiCacheDeps{Redis: f.client})
		t.Cleanup(other.Stop)
		require.NoError(t, other.InvalidateWithVersion(t.Context(), a.hash, a.key.CacheVersion))
		_, known := f.server.apiKeyCache.hints.get(a.hash)
		require.True(t, known, "this process was not told")

		rec := f.get(a.raw)
		assert.Equal(t, http.StatusUnauthorized, rec.Code, "the key read in the same pipeline meets the barrier: %s", rec.Body.String())
		assert.Empty(t, limitOf(t, rec))
		_, known = f.server.apiKeyCache.hints.get(a.hash)
		assert.False(t, known, "a key the lookup refuses is forgotten")
	})

	t.Run("AUTHHINT-14 a key that does not exist leaves no hint and costs no quota read", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)
		stranger := "strait_" + strings.Repeat("c", 64)

		rec := f.get(stranger)

		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		_, known := f.server.apiKeyCache.hints.get(crypto.HashAPIKey(stranger))
		assert.False(t, known)
		for _, trip := range f.log.requests() {
			for _, cmd := range trip {
				assert.NotContains(t, cmd, "strait:cache:quota:", "a key the process never saw has no project to read")
			}
		}
	})

	t.Run("AUTHHINT-15 a locked-out address is refused whatever the pipeline read", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)
		require.Equal(t, http.StatusOK, f.getFrom(a.raw, "203.0.113.50:1234").Code)
		for range 30 {
			f.server.authLimiter.RecordFailureScoped(t.Context(), "203.0.113.50", ratelimit.AuthScopeAPIKey)
		}

		rec := f.getFrom(a.raw, "203.0.113.50:1234")

		assert.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
		assert.Empty(t, limitOf(t, rec), "nothing the speculative reads found reaches the refused caller")
		assert.NotEmpty(t, rec.Header().Get("Retry-After"))
		assert.Equal(t, http.StatusOK, f.getFrom(a.raw, "203.0.113.51:1234").Code, "other addresses are not locked")
	})

	t.Run("AUTHHINT-16 a pipeline that fails is answered by the ordinary reads", func(t *testing.T) {
		t.Parallel()

		a := newHintProject("proj-a", 7, "a")
		f := newHintFixture(t, a)
		require.Equal(t, http.StatusOK, f.get(a.raw).Code)

		f.log.failNextPipeline.Store(true)
		rec := f.get(a.raw)

		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		assert.Equal(t, "7", limitOf(t, rec), "the quota is still the key's project's")
	})
}

// The hints are held in this process only and are bounded.
func TestKeyProjectHints(t *testing.T) {
	t.Parallel()

	t.Run("AUTHHINT-17 the table never holds more than its bound", func(t *testing.T) {
		t.Parallel()
		hints := newKeyProjectHints(8)
		for i := range 100 {
			hints.set("hash-"+strconv.Itoa(i), "proj-"+strconv.Itoa(i))
		}
		assert.LessOrEqual(t, hints.len(), 8)
		last, ok := hints.get("hash-99")
		assert.True(t, ok, "the newest entry is kept")
		assert.Equal(t, "proj-99", last)
	})

	t.Run("AUTHHINT-18 forget drops a hint and a hint can be replaced", func(t *testing.T) {
		t.Parallel()
		hints := newKeyProjectHints(8)
		hints.set("h", "proj-1")
		hints.set("h", "proj-2")
		got, ok := hints.get("h")
		require.True(t, ok)
		assert.Equal(t, "proj-2", got)
		hints.forget("h")
		_, ok = hints.get("h")
		assert.False(t, ok)
		hints.forget("never-set")
	})

	t.Run("AUTHHINT-19 concurrent use is safe", func(t *testing.T) {
		t.Parallel()
		hints := newKeyProjectHints(16)
		var wg sync.WaitGroup
		for i := range 8 {
			wg.Go(func() {
				for j := range 500 {
					key := "h" + strconv.Itoa((i*31+j)%40)
					hints.set(key, "p")
					hints.get(key)
					if j%7 == 0 {
						hints.forget(key)
					}
				}
			})
		}
		wg.Wait()
		assert.LessOrEqual(t, hints.len(), 16)
	})
}

// len is how many hints are held.
func (h *keyProjectHints) len() int {
	if h == nil {
		return 0
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.project)
}
