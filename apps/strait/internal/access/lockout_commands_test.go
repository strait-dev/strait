package access_test

import (
	"context"
	"sync"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/access"
	"strait/internal/domain"
	"strait/internal/ratelimit"
)

// commandLog records the commands a Redis client sent, one entry per round trip.
type commandLog struct {
	mu    sync.Mutex
	trips [][]string
}

func (l *commandLog) DialHook(next redis.DialHook) redis.DialHook { return next }

func (l *commandLog) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		l.add(cmd.Name())
		return next(ctx, cmd)
	}
}

func (l *commandLog) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		names := make([]string, 0, len(cmds))
		for _, c := range cmds {
			names = append(names, c.Name())
		}
		l.add(names...)
		return next(ctx, cmds)
	}
}

func (l *commandLog) add(names ...string) {
	for _, n := range names {
		switch n {
		case "hello", "client", "auth", "select":
			return
		}
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.trips = append(l.trips, names)
}

func (l *commandLog) take() [][]string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.trips
	l.trips = nil
	return out
}

func limiterWithLog(t *testing.T) (*ratelimit.AuthLimiter, *miniredis.Miniredis, *commandLog) {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr(), MaxRetries: -1})
	log := &commandLog{}
	client.AddHook(log)
	t.Cleanup(func() { _ = client.Close() })
	require.NoError(t, client.Ping(context.Background()).Err())
	log.take()
	return ratelimit.NewAuthLimiter(client, true), mr, log
}

// An API key that is right costs one Redis round trip for the lockout, whatever
// the address has done before.
func TestKeyAuthenticator_LockoutRoundTrips(t *testing.T) {
	t.Parallel()
	key := &domain.APIKey{ID: "key-1", ProjectID: testProject, Scopes: []string{domain.PermissionJobsRead}}

	t.Run("AUTHHOT-12 a clean address sends one pipeline and no delete", func(t *testing.T) {
		t.Parallel()
		limiter, _, log := limiterWithLog(t)
		authenticator := keyAuthenticator(key)
		authenticator.Lockout = limiter

		_, _, err := authenticator.Authenticate(context.Background(), "198.51.100.1", "Bearer "+testRawKey)

		require.NoError(t, err)
		trips := log.take()
		require.Len(t, trips, 1)
		assert.ElementsMatch(t, []string{"pttl", "get"}, trips[0])
	})

	t.Run("AUTHHOT-13 typos before the right key are cleared by it", func(t *testing.T) {
		t.Parallel()
		limiter, mr, log := limiterWithLog(t)
		authenticator := keyAuthenticator(key)
		authenticator.Lockout = limiter
		for range 3 {
			_, _, err := authenticator.Authenticate(context.Background(), "198.51.100.2", "Bearer strait_wrong")
			require.Error(t, err)
		}
		require.True(t, mr.Exists("auth:fail:api_key:198.51.100.2"))
		log.take()

		_, _, err := authenticator.Authenticate(context.Background(), "198.51.100.2", "Bearer "+testRawKey)

		require.NoError(t, err)
		assert.False(t, mr.Exists("auth:fail:api_key:198.51.100.2"))
		trips := log.take()
		require.Len(t, trips, 2)
		assert.Equal(t, []string{"del"}, trips[1])
	})

	t.Run("AUTHHOT-14 a locked-out address is refused before the key is read", func(t *testing.T) {
		t.Parallel()
		limiter, _, _ := limiterWithLog(t)
		authenticator := keyAuthenticator(key)
		authenticator.Lockout = limiter
		for range 10 {
			limiter.RecordFailureScoped(context.Background(), "198.51.100.3", ratelimit.AuthScopeAPIKey)
		}

		_, _, err := authenticator.Authenticate(context.Background(), "198.51.100.3", "Bearer "+testRawKey)

		var denied *access.DeniedError
		require.ErrorAs(t, err, &denied)
		assert.Equal(t, access.ErrLockedOut, denied.Kind)
	})
}
