package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/workflows"
)

const (
	limitTestKeyA = "strait_live_aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	limitTestKeyB = "strait_live_bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

// callerLimitServer is a whole server with the limits of a fresh install unless change says otherwise. It knows two
// API keys, of one project that has no limit.
func callerLimitServer(t *testing.T, change func(*config.Config)) *Server {
	t.Helper()
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = client.Close() })
	cfg := &config.Config{
		InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey, MaxBulkTriggerItems: 500,
		RateLimitRequests: 5, RateLimitWindow: time.Minute, TriggerRateLimitWindow: time.Minute,
	}
	if change != nil {
		change(cfg)
	}
	const project = "0198f1a2-0000-7000-8000-00000000000a"
	keys := map[string]string{
		hashAPIKey(limitTestKeyA): "0198f1a2-0000-7000-8000-0000000000a1", hashAPIKey(limitTestKeyB): "0198f1a2-0000-7000-8000-0000000000b1",
	}
	srv := NewServer(ServerDeps{
		Config: cfg, Queue: &mockQueue{}, RedisClient: client,
		Store: &APIStoreMock{GetAPIKeyByHashFunc: func(_ context.Context, hash string) (*domain.APIKey, error) {
			if id := keys[hash]; id != "" {
				return &domain.APIKey{ID: id, ProjectID: project, Scopes: []string{domain.PermissionAll}}, nil
			}
			return nil, store.ErrAPIKeyNotFound
		}},
	})
	closeOnCleanup(t, srv)
	return srv
}

// limitedAt sends requests and returns the number of the first one that was limited, and 0 for none.
func limitedAt(srv *Server, requests int, method, path, credential string) int {
	for i := 1; i <= requests; i++ {
		req := httptest.NewRequestWithContext(context.Background(), method, path, strings.NewReader(`{}`))
		req.Header.Set("Content-Type", "application/json")
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code == http.StatusTooManyRequests {
			return i
		}
	}
	return 0
}

func TestCallerRateLimits(t *testing.T) {
	t.Parallel()
	const (
		me      = "/v2/me"
		trigger = "/v2/jobs/0198f1a2-0000-7000-8000-000000000001/trigger"
		bulk    = "/v2/jobs/0198f1a2-0000-7000-8000-000000000001/bulk-trigger"
		rotate  = "/v2/api-keys/0198f1a2-0000-7000-8000-000000000001/rotate" // 10 a minute
		public  = "/schemas/v1/strait.json"
		device  = "/v2/device-codes/token"
		runID   = "0198f1a2-0000-7000-8000-0000000000c1"
		ofRun   = "/v2/sdk/runs/" + runID + "/heartbeat"
	)

	t.Run("REST-107 a valid key has no built-in limit, on any route or for triggers", func(t *testing.T) {
		t.Parallel()
		srv := callerLimitServer(t, nil)
		assert.Zero(t, limitedAt(srv, 200, http.MethodGet, me, limitTestKeyA))
		assert.Zero(t, limitedAt(srv, 50, http.MethodPost, trigger, limitTestKeyA))
		assert.Zero(t, limitedAt(srv, 50, http.MethodPost, bulk, limitTestKeyA))
	})

	t.Run("REST-107 a call with the token of a run has no built-in limit", func(t *testing.T) {
		t.Parallel()
		srv := callerLimitServer(t, nil)
		token, err := crypto.SignRunToken(testJWTSigningKey, crypto.RunTokenClaims{Attempt: 1, Claim: 1, Subject: runID}, time.Now().Add(time.Hour))
		require.NoError(t, err)
		assert.Zero(t, limitedAt(srv, 50, http.MethodPost, ofRun, token))

		now := time.Now()
		call := workflows.CallToken{RunTokenClaims: crypto.RunTokenClaims{Attempt: 1, Claim: 1, Subject: runID}, ProjectID: "proj-1"}
		token, err = workflows.SignCallToken(testJWTSigningKey, call, now, now.Add(time.Hour))
		require.NoError(t, err)
		assert.Zero(t, limitedAt(callerLimitServer(t, nil), 50, http.MethodPost, "/v2/sdk/runs/"+runID+"/steps", token), "the call of a workflow")
	})

	t.Run("REST-103 a request that has not signed in is limited by its address", func(t *testing.T) {
		t.Parallel()
		for name, credential := range map[string]string{"no credential": "", "a made-up run token": "aa.bb.cc", "a made-up key": "strait_live_nobody"} {
			srv := callerLimitServer(t, nil)
			switch credential {
			case "strait_live_nobody":
				at := limitedAt(srv, 50, http.MethodGet, me, credential)
				assert.NotZero(t, at, name)
				assert.LessOrEqual(t, at, 12, "%s: the lockout of the address stops it", name)
			case "":
				assert.Equal(t, 6, limitedAt(srv, 50, http.MethodGet, me, credential), name)
			default:
				assert.Equal(t, 6, limitedAt(srv, 50, http.MethodPost, ofRun, credential), name)
			}
		}
	})

	t.Run("REST-103 a credential does not lift the limit of a route that nobody signs in to", func(t *testing.T) {
		t.Parallel()
		for _, credential := range []string{"", "strait_live_nobody", limitTestKeyA} {
			assert.Equal(t, 6, limitedAt(callerLimitServer(t, nil), 20, http.MethodGet, public, credential), "public with %q", credential)
			at := limitedAt(callerLimitServer(t, nil), 20, http.MethodPost, device, credential)
			assert.NotZero(t, at, "device login with %q", credential)
			assert.LessOrEqual(t, at, 6, "device login with %q", credential)
		}
	})

	t.Run("REST-107 a trigger limit applies when an operator sets it, to each key apart", func(t *testing.T) {
		t.Parallel()
		srv := callerLimitServer(t, func(c *config.Config) { c.TriggerRateLimitRequests = 3 })
		assert.Equal(t, 4, limitedAt(srv, 20, http.MethodPost, trigger, limitTestKeyA))
		assert.Equal(t, 4, limitedAt(srv, 20, http.MethodPost, trigger, limitTestKeyB), "another key from the same address")
	})

	t.Run("REST-107 the fixed limit of a route counts each key apart", func(t *testing.T) {
		t.Parallel()
		srv := callerLimitServer(t, nil)
		assert.Equal(t, 11, limitedAt(srv, 20, http.MethodPost, rotate, limitTestKeyA))
		assert.Equal(t, 11, limitedAt(srv, 20, http.MethodPost, rotate, limitTestKeyB))
	})
}
