package usage

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/ratelimit"
	"strait/internal/store"
)

// settingsStore is the project settings, with the number of reads and an outage switch.
type settingsStore struct {
	mu       sync.Mutex
	settings map[string]domain.GatewayLimitSettings
	err      error
	reads    int
	lists    [][]string
}

func (s *settingsStore) GetGatewayLimits(_ context.Context, scope store.ProjectScope) (domain.GatewayLimitSettings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reads++
	return s.settings[scope.ProjectID()], s.err
}

func (s *settingsStore) ListGatewayLimits(_ context.Context, _ store.SystemScope, projectIDs []string) (map[string]domain.GatewayLimitSettings, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lists = append(s.lists, projectIDs)
	listed := make(map[string]domain.GatewayLimitSettings)
	for _, id := range projectIDs {
		if settings, ok := s.settings[id]; ok {
			listed[id] = settings
		}
	}
	return listed, s.err
}

func (s *settingsStore) set(projectID string, settings domain.GatewayLimitSettings, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.settings == nil {
		s.settings = make(map[string]domain.GatewayLimitSettings)
	}
	s.settings[projectID], s.err = settings, err
}

func TestGatewayLimits_WhereALimitComesFrom(t *testing.T) {
	t.Parallel()
	for _, limit := range []struct {
		key     LimitKey
		builtin int64
	}{
		{LimitWorkers, 1000},
		{LimitWorkersPerKey, 100},
		{LimitWorkerMessagesPerSecond, 200},
		{LimitServeCallbacksPerSecond, 200},
	} {
		key := string(limit.key)
		for _, c := range []struct {
			name    string
			config  string
			setting int64
			mode    Mode
			want    gatewayLimit
		}{
			{"nothing set is the default", "", 0, ModeEnforce, gatewayLimit{value: limit.builtin, enforced: limit.builtin}},
			{"an instance default", `{"default":{"` + key + `":7}}`, 0, ModeEnforce, gatewayLimit{value: 7, enforced: 7}},
			{"a project in config", `{"default":{"` + key + `":7},"projects":{"p1":{"` + key + `":8}}}`, 0, ModeEnforce, gatewayLimit{value: 8, enforced: 8}},
			{"the project's setting comes first", `{"projects":{"p1":{"` + key + `":8}}}`, 5000, ModeEnforce, gatewayLimit{value: 5000, enforced: 5000}},
			{"a setting limits an unlimited project", `{"projects":{"p1":{"` + key + `":"unlimited"}}}`, 9, ModeEnforce, gatewayLimit{value: 9, enforced: 9}},
			{"unlimited only by name", `{"projects":{"p1":{"` + key + `":"unlimited"}}}`, 0, ModeEnforce, gatewayLimit{unlimited: true}},
			{"warn mode keeps the default as a guard", `{"default":{"` + key + `":7}}`, 0, ModeWarn, gatewayLimit{value: 7, enforced: limit.builtin}},
			{"disabled mode keeps the default as a guard", "", 0, ModeDisabled, gatewayLimit{value: limit.builtin, enforced: limit.builtin}},
			{"warn mode does not lower a higher limit", `{"default":{"` + key + `":9000}}`, 0, ModeWarn, gatewayLimit{value: 9000, enforced: 9000}},
		} {
			t.Run("SDK-084 "+key+" "+c.name, func(t *testing.T) {
				t.Parallel()
				limits := NewGatewayLimits(newHarness(t, c.config, c.mode).svc, &settingsStore{})
				got := limits.resolve("p1", limit.key, c.setting)
				if c.want.unlimited && c.mode != ModeEnforce {
					c.want.enforced = limit.builtin
				}
				got.enforced = map[bool]int64{true: c.want.enforced, false: got.enforced}[got.unlimited]
				assert.Equal(t, c.want, got)
				assert.Equal(t, c.want.unlimited, got.rate() == 0, "zero means unlimited and nothing else")
			})
		}
	}
}

func TestGatewayLimits_Settings(t *testing.T) {
	t.Parallel()
	const lease = time.Minute
	setup := func(t *testing.T, config string) (*settingsStore, *GatewayLimits, *ConnectionLimiter, *clock) {
		t.Helper()
		h := newHarness(t, config, ModeEnforce)
		settings := &settingsStore{}
		limits := NewGatewayLimits(h.svc, settings)
		return settings, limits, NewConnectionLimiter(limits, nil), h.clock
	}

	t.Run("SDK-084 a changed limit reaches new connects and open streams", func(t *testing.T) {
		t.Parallel()
		settings, limits, l, _ := setup(t, "")
		settings.set("p1", domain.GatewayLimitSettings{MaxWorkers: 1, WorkerMessagesPerSecond: 50}, nil)
		open, err := l.ReserveConnection(t.Context(), streamOf("p1", "a"), lease)
		require.NoError(t, err)
		assert.EqualValues(t, 50, open.MessagesPerSecond())
		_, err = l.ReserveConnection(t.Context(), streamOf("p1", "b"), lease)
		requireOver(t, err, LimitWorkers, 1)

		settings.set("p1", domain.GatewayLimitSettings{MaxWorkers: 2, WorkerMessagesPerSecond: 70}, nil)
		limits.Refresh(t.Context())

		assert.EqualValues(t, 70, open.MessagesPerSecond())
		_, err = l.ReserveConnection(t.Context(), streamOf("p1", "b"), lease)
		require.NoError(t, err)

		settings.set("p1", domain.GatewayLimitSettings{}, nil)
		limits.Refresh(t.Context())
		assert.EqualValues(t, 200, open.MessagesPerSecond(), "a setting that is gone is the default again")

		settings.set("p1", domain.GatewayLimitSettings{WorkerMessagesPerSecond: 1}, nil)
		limits.Refresh(t.Context())
		assert.EqualValues(t, 50, open.MessagesPerSecond(), "a heartbeat behind a flood still arrives within the lease")
	})

	t.Run("WRK-Q16 a settings read that fails keeps the last known limits", func(t *testing.T) {
		t.Parallel()
		settings, limits, l, _ := setup(t, "")
		settings.set("p1", domain.GatewayLimitSettings{MaxWorkersPerKey: 1, WorkerMessagesPerSecond: 50}, nil)
		open, err := l.ReserveConnection(t.Context(), streamOf("p1", "a"), lease)
		require.NoError(t, err)

		settings.set("p1", domain.GatewayLimitSettings{}, errors.New("database is away"))
		limits.Refresh(t.Context())

		assert.EqualValues(t, 50, open.MessagesPerSecond())
		_, err = l.ReserveConnection(t.Context(), streamOf("p1", "b"), lease)
		requireOver(t, err, LimitWorkersPerKey, 1)
	})

	t.Run("WRK-Q16 a project that was never read has the configured limits or the defaults, never none", func(t *testing.T) {
		t.Parallel()
		settings, limits, l, _ := setup(t, `{"projects":{"p2":{"workers":1}}}`)
		settings.set("p1", domain.GatewayLimitSettings{WorkerMessagesPerSecond: 50}, errors.New("database is away"))
		open, err := l.ReserveConnection(t.Context(), streamOf("p1", "a"), lease)
		require.NoError(t, err)
		assert.EqualValues(t, 200, open.MessagesPerSecond())
		_, err = l.ReserveConnection(t.Context(), streamOf("p2", "a"), lease)
		require.NoError(t, err)
		_, err = l.ReserveConnection(t.Context(), streamOf("p2", "b"), lease)
		requireOver(t, err, LimitWorkers, 1)

		settings.set("p1", domain.GatewayLimitSettings{WorkerMessagesPerSecond: 50}, nil)
		limits.Refresh(t.Context())
		assert.EqualValues(t, 50, open.MessagesPerSecond(), "the next refresh reads what the connect could not")
	})

	t.Run("WRK-048 connects, renewals and message checks of a known project read no settings", func(t *testing.T) {
		t.Parallel()
		settings, _, l, _ := setup(t, "")
		for i := range 50 {
			open, err := l.ReserveConnection(t.Context(), streamOf("p1", strconv.Itoa(i)), lease)
			require.NoError(t, err)
			for range 100 {
				open.MessagesPerSecond()
			}
			l.RenewConnections(t.Context(), []domain.WorkerConnectionRef{streamOf("p1", strconv.Itoa(i))}, lease)
		}
		assert.Equal(t, 1, settings.reads)
		assert.Empty(t, settings.lists)
	})

	t.Run("SDK-084 a project is refreshed while it has a stream and forgotten once idle", func(t *testing.T) {
		t.Parallel()
		settings, limits, l, clk := setup(t, "")
		open, err := l.ReserveConnection(t.Context(), streamOf("p1", "a"), lease)
		require.NoError(t, err)
		clk.t = clk.t.Add(2 * gatewayLimitsIdle)
		limits.Refresh(t.Context())
		assert.Equal(t, [][]string{{"p1"}}, settings.lists)

		open.Release()
		open.Release()
		clk.t = clk.t.Add(gatewayLimitsIdle)
		limits.Refresh(t.Context())
		assert.Len(t, settings.lists, 1)
		assert.Empty(t, limits.projects)
		assert.Empty(t, l.leases)
	})

	t.Run("SDK-084 a refused connect does not keep the project in memory", func(t *testing.T) {
		t.Parallel()
		_, limits, l, clk := setup(t, `{"default":{"workers":1}}`)
		open, err := l.ReserveConnection(t.Context(), streamOf("p1", "a"), lease)
		require.NoError(t, err)
		_, err = l.ReserveConnection(t.Context(), streamOf("p1", "b"), lease)
		require.Error(t, err)
		open.Release()
		clk.t = clk.t.Add(gatewayLimitsIdle)
		limits.Refresh(t.Context())
		assert.Empty(t, limits.projects)
	})
}

// fakeBucket answers with what is left of a budget that never refills.
type fakeBucket struct {
	left  map[string]int64
	calls int
}

func (b *fakeBucket) TakeToken(_ context.Context, key string, perSecond, burst int64) (int64, time.Duration) {
	b.calls++
	if b.left == nil {
		b.left = make(map[string]int64)
	}
	if _, ok := b.left[key]; !ok {
		b.left[key] = burst
	}
	if b.left[key] == 0 {
		return 0, time.Second / time.Duration(perSecond)
	}
	b.left[key]--
	return b.left[key], 0
}

func TestCallbackLimiter(t *testing.T) {
	t.Parallel()
	setup := func(t *testing.T, config string, bucket CallbackBucket) (*settingsStore, *GatewayLimits, *CallbackLimiter) {
		t.Helper()
		settings := &settingsStore{}
		limits := NewGatewayLimits(newHarness(t, config, ModeEnforce).svc, settings)
		return settings, limits, NewCallbackLimiter(limits, bucket)
	}

	t.Run("USE-054 the default is the message limit, with two seconds of burst", func(t *testing.T) {
		t.Parallel()
		_, _, callbacks := setup(t, "", &fakeBucket{})
		for i := range int64(400) {
			quota, err := callbacks.Admit(t.Context(), "p1")
			require.NoError(t, err)
			require.Equal(t, CallbackQuota{Limited: true, PerSecond: 200, Remaining: 399 - i}, quota)
		}
		_, err := callbacks.Admit(t.Context(), "p1")
		requireOver(t, err, LimitServeCallbacksPerSecond, 200)
		var over *OverLimitError
		require.ErrorAs(t, err, &over)
		assert.Equal(t, fixedNow.Add(5*time.Millisecond), over.ResetAt)
	})

	t.Run("USE-054 two projects have buckets of their own", func(t *testing.T) {
		t.Parallel()
		_, _, callbacks := setup(t, `{"default":{"serve_callbacks_per_second":1}}`, &fakeBucket{})
		for range 2 {
			_, err := callbacks.Admit(t.Context(), "p1")
			require.NoError(t, err)
		}
		_, err := callbacks.Admit(t.Context(), "p1")
		requireOver(t, err, LimitServeCallbacksPerSecond, 1)
		_, err = callbacks.Admit(t.Context(), "p2")
		require.NoError(t, err)
	})

	t.Run("USE-054 unlimited counts nothing and a changed setting takes effect", func(t *testing.T) {
		t.Parallel()
		bucket := &fakeBucket{}
		settings, limits, callbacks := setup(t, `{"default":{"serve_callbacks_per_second":"unlimited"}}`, bucket)
		quota, err := callbacks.Admit(t.Context(), "p1")
		require.NoError(t, err)
		assert.Equal(t, CallbackQuota{}, quota)
		assert.Zero(t, bucket.calls)

		settings.set("p1", domain.GatewayLimitSettings{ServeCallbacksPerSecond: 3}, nil)
		limits.Refresh(t.Context())
		quota, err = callbacks.Admit(t.Context(), "p1")
		require.NoError(t, err)
		assert.Equal(t, CallbackQuota{Limited: true, PerSecond: 3, Remaining: 5}, quota)
	})

	// The route of P5 is stood in for by a handler that answers as the REST mapping does.
	t.Run("REST-117 a serve handler over its limit gets 429 with the rate limit headers", func(t *testing.T) {
		t.Parallel()
		_, _, callbacks := setup(t, `{"projects":{"busy":{"serve_callbacks_per_second":1}}}`, ratelimit.NewRedisRateLimiter(nil, true))
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			quota, err := callbacks.Admit(r.Context(), r.URL.Query().Get("project"))
			w.Header().Set("X-Ratelimit-Limit", strconv.FormatInt(quota.PerSecond, 10))
			w.Header().Set("X-Ratelimit-Remaining", strconv.FormatInt(quota.Remaining, 10))
			if errors.Is(err, ErrOverLimit) {
				w.WriteHeader(http.StatusTooManyRequests)
			}
		}))
		defer server.Close()
		call := func(project string) (int, string) {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+"?project="+project, http.NoBody)
			require.NoError(t, err)
			response, err := http.DefaultClient.Do(request)
			require.NoError(t, err)
			defer func() { _ = response.Body.Close() }()
			return response.StatusCode, response.Header.Get("X-Ratelimit-Limit") + "/" + response.Header.Get("X-Ratelimit-Remaining")
		}

		for _, left := range []string{"1/1", "1/0"} {
			status, headers := call("busy")
			assert.Equal(t, http.StatusOK, status)
			assert.Equal(t, left, headers)
		}
		status, headers := call("busy")
		assert.Equal(t, http.StatusTooManyRequests, status)
		assert.Equal(t, "1/0", headers)
		status, _ = call("quiet")
		assert.Equal(t, http.StatusOK, status, "another project's handlers are not limited by it")
	})
}
