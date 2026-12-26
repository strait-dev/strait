package rest

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
)

// A key the process could not look up refuses the request and says nothing about
// the key, so it must not count as a failed sign-in of the address.
func TestAuthOutageDoesNotLockOut(t *testing.T) {
	t.Parallel()
	const attempts = 12

	for name, known := range map[string]bool{"a key this process has seen": true, "a key this process has not seen": false} {
		t.Run("ACC-222 an outage refuses "+name+" and the right key works after it", func(t *testing.T) {
			t.Parallel()
			a := newHintProject("proj-a", 100, "a")
			f := newHintFixture(t, a)
			var down atomic.Bool
			answer := f.store.GetAPIKeyByHashFunc
			f.store.GetAPIKeyByHashFunc = func(ctx context.Context, hash string) (*domain.APIKey, error) {
				if down.Load() {
					return nil, errors.New("connection refused")
				}
				return answer(ctx, hash)
			}
			if known {
				require.Equal(t, http.StatusOK, f.get(a.raw).Code)
				f.server.apiKeyCache.tier.Invalidate(context.Background(), a.hash)
			}

			down.Store(true)
			for range attempts {
				rec := f.get(a.raw)
				require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
				require.NotContains(t, rec.Body.String(), "connection refused")
			}
			down.Store(false)

			rec := f.get(a.raw)
			assert.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
		})
	}

	t.Run("ACC-223 wrong keys are refused, then their address is blocked", func(t *testing.T) {
		t.Parallel()
		a := newHintProject("proj-a", 100, "a")
		f := newHintFixture(t, a)

		codes := map[int]int{}
		for range attempts {
			codes[f.get("strait_wrong").Code]++
		}

		assert.Positive(t, codes[http.StatusUnauthorized])
		assert.Positive(t, codes[http.StatusTooManyRequests])
		assert.Len(t, codes, 2)
		assert.Equal(t, http.StatusTooManyRequests, f.get(a.raw).Code)
	})
}

func TestOIDCOutageDoesNotLockOut(t *testing.T) {
	t.Parallel()

	t.Run("ACC-225 an issuer whose keys cannot be fetched counts against nobody", func(t *testing.T) {
		t.Parallel()
		issuer := httptest.NewServer(http.NotFoundHandler())
		url := issuer.URL
		issuer.Close()
		redisClient := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
		t.Cleanup(func() { _ = redisClient.Close() })
		srv := NewServer(ServerDeps{
			Config: &config.Config{
				InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey,
				OIDCEnabled: true, OIDCIssuer: "https://idp.test", OIDCAudience: "strait-api", OIDCJWKSURL: url,
			},
			Store: &APIStoreMock{}, Queue: &mockQueue{}, RedisClient: redisClient,
		})
		closeOnCleanup(t, srv)
		key, err := rsa.GenerateKey(rand.Reader, 2048)
		require.NoError(t, err)
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
			"iss": "https://idp.test", "aud": "strait-api", "sub": "user-1",
			"iat": time.Now().Unix(), "exp": time.Now().Add(time.Hour).Unix(),
		})
		token.Header["kid"] = "key-1"
		signed, err := token.SignedString(key)
		require.NoError(t, err)

		for range 12 {
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/jobs", nil)
			req.Header.Set("Authorization", "Bearer "+signed)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			require.Equal(t, http.StatusInternalServerError, rec.Code, rec.Body.String())
		}
	})
}
