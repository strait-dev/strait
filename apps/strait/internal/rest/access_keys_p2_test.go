//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

const accKeyAuthPath = "/v2/secrets?environment=production"

func accKeyServer(t *testing.T, key *domain.APIKey, ms *APIStoreMock) *Server {
	t.Helper()
	if ms.GetAPIKeyByHashFunc == nil {
		ms.GetAPIKeyByHashFunc = func(_ context.Context, keyHash string) (*domain.APIKey, error) {
			if keyHash == key.KeyHash {
				return key, nil
			}
			return nil, store.ErrAPIKeyNotFound
		}
	}
	if ms.TouchAPIKeyLastUsedFunc == nil {
		ms.TouchAPIKeyLastUsedFunc = func(_ context.Context, _ string) error { return nil }
	}
	if ms.ListJobSecretsFunc == nil {
		ms.ListJobSecretsFunc = func(_ context.Context, _ store.TenantScope, _ string, _ string, _ int, _ *domain.PageCursor) ([]domain.JobSecret, error) {
			return nil, nil
		}
	}
	if ms.AppendAuditEventsFunc == nil {
		ms.AppendAuditEventsFunc = perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error { return nil })
	}
	return newTestServer(t, ms, &mockQueue{}, nil)
}

func accKeyCall(srv *Server, rawKey string) *httptest.ResponseRecorder {
	req := httptest.NewRequestWithContext(context.Background(), http.MethodGet, accKeyAuthPath, nil)
	req.Header.Set("Authorization", "Bearer "+rawKey)
	req.Header.Set("X-Project-Id", "proj-1")
	req.RemoteAddr = "198.51.100.7:4000"
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	return w
}

func TestAccessKeyLifecycleP2(t *testing.T) {
	t.Parallel()

	t.Run("ACC-010 the call after a revoke is rejected even though the key sat in the auth cache", func(t *testing.T) {
		t.Parallel()
		const rawKey = "strait_cache_revoke_key_for_testing_0001"
		var revoked atomic.Bool
		revokedAt := time.Now()
		keyView := func() *domain.APIKey {
			k := &domain.APIKey{
				ID: "key-warm", ProjectID: "proj-1", Name: "warm", KeyHash: hashAPIKey(rawKey),
				KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionAll}, CacheVersion: 1,
			}
			if revoked.Load() {
				k.RevokedAt = &revokedAt
				k.CacheVersion = 2
			}
			return k
		}
		ms := &APIStoreMock{
			GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) { return keyView(), nil },
			GetAPIKeyByIDFunc:   func(_ context.Context, _ store.ProjectScope, _ string) (*domain.APIKey, error) { return keyView(), nil },
			RevokeAPIKeyFunc:    func(_ context.Context, _ store.ProjectScope, _ string) error { revoked.Store(true); return nil },
		}
		srv := accKeyServer(t, nil, ms)

		for range 2 {
			require.NotEqual(t, http.StatusUnauthorized, accKeyCall(srv, rawKey).Code, "key works and is now cached")
		}

		rev := httptest.NewRecorder()
		srv.ServeHTTP(rev, authedProjectRequest(http.MethodDelete, "/v2/api-keys/key-warm", "", "proj-1"))
		require.Equal(t, http.StatusNoContent, rev.Code, rev.Body.String())

		after := accKeyCall(srv, rawKey)
		require.Equal(t, http.StatusUnauthorized, after.Code)
		assert.Contains(t, after.Body.String(), "revoked")
	})

	t.Run("ACC-012 a key is rejected at the instant of expires_at and accepted one second before", func(t *testing.T) {
		t.Parallel()
		const rawKey = "strait_expiry_boundary_key_for_testing_1"
		expiresAt := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
		key := &domain.APIKey{
			ID: "key-exp", ProjectID: "proj-1", Name: "exp", KeyHash: hashAPIKey(rawKey),
			KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionAll}, ExpiresAt: &expiresAt,
		}
		srv := accKeyServer(t, key, &APIStoreMock{})

		for _, tc := range []struct {
			name   string
			at     time.Time
			wantOK bool
		}{
			{"one second before", expiresAt.Add(-time.Second), true},
			{"one nanosecond before", expiresAt.Add(-time.Nanosecond), true},
			{"the instant", expiresAt, false},
			{"one second after", expiresAt.Add(time.Second), false},
		} {
			srv.authClock = func() time.Time { return tc.at }
			w := accKeyCall(srv, rawKey)
			if tc.wantOK {
				assert.NotEqual(t, http.StatusUnauthorized, w.Code, tc.name)
			} else {
				assert.Equal(t, http.StatusUnauthorized, w.Code, tc.name)
				assert.Contains(t, w.Body.String(), "expired", tc.name)
			}
		}
	})

	t.Run("ACC-042 the old key is rejected at the instant its grace window ends and accepted one second before", func(t *testing.T) {
		t.Parallel()
		const rawKey = "strait_grace_boundary_key_for_testing_01"
		graceEnd := time.Date(2026, 12, 6, 13, 0, 0, 0, time.UTC)
		key := &domain.APIKey{
			ID: "key-grace", ProjectID: "proj-1", Name: "grace", KeyHash: hashAPIKey(rawKey),
			KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionAll},
			ReplacedByKeyID: "key-next", GraceExpiresAt: &graceEnd,
		}
		srv := accKeyServer(t, key, &APIStoreMock{})

		for _, tc := range []struct {
			name   string
			at     time.Time
			wantOK bool
		}{
			{"one second before", graceEnd.Add(-time.Second), true},
			{"the instant", graceEnd, false},
			{"one minute after", graceEnd.Add(time.Minute), false},
		} {
			srv.authClock = func() time.Time { return tc.at }
			w := accKeyCall(srv, rawKey)
			if tc.wantOK {
				assert.NotEqual(t, http.StatusUnauthorized, w.Code, tc.name)
			} else {
				assert.Equal(t, http.StatusUnauthorized, w.Code, tc.name)
				assert.Contains(t, w.Body.String(), "grace period", tc.name)
			}
		}
	})

	t.Run("ACC-016 a failing last_used_at write does not fail the request", func(t *testing.T) {
		t.Parallel()
		const rawKey = "strait_touch_failure_key_for_testing_001"
		key := &domain.APIKey{
			ID: "key-touch", ProjectID: "proj-1", Name: "touch", KeyHash: hashAPIKey(rawKey),
			KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionAll},
		}
		touched := make(chan struct{}, 1)
		srv := accKeyServer(t, key, &APIStoreMock{
			TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error {
				touched <- struct{}{}
				return errors.New("database is down")
			},
		})
		require.NotEqual(t, http.StatusUnauthorized, accKeyCall(srv, rawKey).Code)
		select {
		case <-touched:
		case <-time.After(5 * time.Second):
			t.Fatal("the touch write never ran")
		}
	})

	t.Run("ACC-016 a slow last_used_at write does not delay the request and runs under a deadline", func(t *testing.T) {
		t.Parallel()
		const rawKey = "strait_touch_slow_key_for_testing_000001"
		key := &domain.APIKey{
			ID: "key-slow", ProjectID: "proj-1", Name: "slow", KeyHash: hashAPIKey(rawKey),
			KeyPrefix: rawKey[:domain.APIKeyPrefixLen], Scopes: []string{domain.PermissionAll},
		}
		release := make(chan struct{})
		started := make(chan time.Duration, 1)
		srv := accKeyServer(t, key, &APIStoreMock{
			TouchAPIKeyLastUsedFunc: func(ctx context.Context, _ string) error {
				deadline, ok := ctx.Deadline()
				if !ok {
					started <- -1
				} else {
					started <- time.Until(deadline)
				}
				select {
				case <-release:
				case <-ctx.Done():
				}
				return ctx.Err()
			},
		})
		t.Cleanup(func() { close(release) })

		begin := time.Now()
		w := accKeyCall(srv, rawKey)
		elapsed := time.Since(begin)
		require.NotEqual(t, http.StatusUnauthorized, w.Code)
		assert.Less(t, elapsed, time.Second, "the request must not wait for the touch")

		select {
		case remaining := <-started:
			assert.Positive(t, remaining, "the touch runs under its own bounded context")
			assert.LessOrEqual(t, remaining, 2*time.Second)
		case <-time.After(5 * time.Second):
			t.Fatal("the touch write never started")
		}
	})

	t.Run("ACC-017 keys of every length are rejected with one lookup each", func(t *testing.T) {
		t.Parallel()
		var lookups atomic.Int64
		ms := &APIStoreMock{
			GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
				lookups.Add(1)
				return nil, store.ErrAPIKeyNotFound
			},
		}
		srv := accKeyServer(t, nil, ms)

		const attempts = 200
		for n := range attempts {
			suffix := make([]byte, n)
			for i := range suffix {
				suffix[i] = byte('a' + (i+n)%26)
			}
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, accKeyAuthPath, nil)
			req.Header.Set("Authorization", "Bearer strait_"+string(suffix))
			req.Header.Set("X-Project-Id", "proj-1")
			// A distinct client address per attempt keeps the lockout out of this check.
			req.RemoteAddr = fmt.Sprintf("203.0.%d.%d:4000", n/250, n%250+1)
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			require.Equal(t, http.StatusUnauthorized, w.Code, "length %d", n)
		}
		assert.Equal(t, int64(attempts), lookups.Load(),
			"a wrong key costs exactly one hash lookup whatever its length; no byte-wise comparison against a stored key exists")
	})
}

func TestAccessKeyGrantAndListP2(t *testing.T) {
	t.Parallel()

	callerCtx := func(scopes ...string) context.Context {
		ctx := context.WithValue(context.Background(), ctxScopesKey, scopes)
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		return context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	}

	t.Run("ACC-028 a caller cannot create a key with a scope it does not hold", func(t *testing.T) {
		t.Parallel()
		var created atomic.Int32
		ms := &APIStoreMock{
			GetProjectQuotaFunc: func(_ context.Context, _ store.ProjectScope) (*store.ProjectQuota, error) { return nil, nil },
			CreateAPIKeyFunc:    func(_ context.Context, k *domain.APIKey) error { created.Add(1); k.ID = "new"; return nil },
			AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error {
				return nil
			}),
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)
		exp := 30
		create := func(scopes ...string) error {
			_, err := srv.handleCreateAPIKey(callerCtx(domain.PermissionAPIKeysManage, domain.PermissionJobsRead), &CreateAPIKeyInput{Body: CreateAPIKeyRequest{
				ProjectID: "proj-1", Name: "k", Scopes: scopes, ExpiresIn: &exp,
			}})
			return err
		}

		require.True(t, isHumaStatusError(create(domain.PermissionJobsWrite), http.StatusForbidden), "a scope the caller lacks")
		require.True(t, isHumaStatusError(create(domain.PermissionJobsRead, domain.PermissionJobsWrite), http.StatusForbidden), "one allowed, one not")
		require.True(t, isHumaStatusError(create(domain.PermissionAll), http.StatusForbidden), "the wildcard")
		assert.Zero(t, created.Load(), "nothing was written for any rejected request")

		require.NoError(t, create(domain.PermissionJobsRead), "a scope the caller holds")
		assert.Equal(t, int32(1), created.Load())
	})

	t.Run("ACC-035 the key list body carries no hash and no rotation webhook secret", func(t *testing.T) {
		t.Parallel()
		now := time.Now()
		ms := &APIStoreMock{
			ListAPIKeysByProjectFunc: func(_ context.Context, _ string, _ int, _ *domain.PageCursor) ([]domain.APIKey, error) {
				return []domain.APIKey{{
					ID: "key-1", ProjectID: "proj-1", Name: "listed", KeyPrefix: "strait_abcde",
					KeyHash: "deadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeefdeadbeef",
					Scopes:  []string{domain.PermissionJobsRead}, CreatedAt: now,
					RotationWebhookURL: "https://example.com/hook", RotationWebhookSecret: []byte("sealed-webhook-secret-bytes"),
				}}, nil
			},
			AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error { return nil }),
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		out, err := srv.handleListAPIKeys(callerCtx(domain.PermissionAPIKeysManage), &ListAPIKeysInput{})
		require.NoError(t, err)
		body, err := json.Marshal(out.Body)
		require.NoError(t, err)

		text := string(body)
		assert.Contains(t, text, "strait_abcde", "the prefix and metadata are shown")
		assert.Contains(t, text, "listed")
		assert.NotContains(t, text, "deadbeef", "key_hash is never serialized")
		assert.NotContains(t, text, "key_hash")
		assert.NotContains(t, text, "sealed-webhook-secret")
		assert.NotContains(t, text, "rotation_webhook_secret")
	})
}

func TestAccessKeyRotationP2(t *testing.T) {
	t.Parallel()

	rotateCtx := func() context.Context {
		ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.PermissionAll})
		ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
		return context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	}
	future := time.Now().Add(24 * time.Hour)
	baseKey := func(id string) *domain.APIKey {
		return &domain.APIKey{ID: id, ProjectID: "proj-1", Name: "k", Scopes: []string{domain.PermissionJobsRead}, ExpiresAt: &future, KeyHash: "h-" + id}
	}

	t.Run("ACC-043 grace of 0 and negative fall back to 60, 10080 is accepted, 10081 is rejected", func(t *testing.T) {
		t.Parallel()
		var graceMinutes atomic.Int64
		var writes atomic.Int32
		ms := &APIStoreMock{
			GetAPIKeyByIDFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
				return baseKey(id), nil
			},
			GetProjectQuotaFunc: func(_ context.Context, _ store.ProjectScope) (*store.ProjectQuota, error) {
				return nil, nil
			},
			CreateAPIKeyFunc: func(_ context.Context, k *domain.APIKey) error { writes.Add(1); k.ID = "new"; return nil },
			MarkAPIKeyRotatedFunc: func(_ context.Context, _, _ string, grace time.Time) error {
				graceMinutes.Store(int64(time.Until(grace).Round(time.Minute) / time.Minute))
				return nil
			},
			AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error { return nil }),
		}
		srv := newTestServer(t, ms, nil, nil)
		rotate := func(minutes int) error {
			_, err := srv.handleRotateAPIKey(rotateCtx(), &RotateAPIKeyInput{KeyID: "key-1", Body: RotateAPIKeyRequest{GracePeriodSecs: minutes * 60}})
			return err
		}

		for _, tc := range []struct{ in, want int }{{0, 60}, {-1, 60}, {-10080, 60}, {1, 1}, {10080, 10080}} {
			require.NoError(t, rotate(tc.in), "grace %d", tc.in)
			assert.EqualValues(t, tc.want, graceMinutes.Load(), "grace %d", tc.in)
		}

		before := writes.Load()
		err := rotate(10081)
		require.True(t, isHumaStatusError(err, http.StatusBadRequest), "10081 is over the 7 day cap")
		assert.Equal(t, before, writes.Load(), "nothing is written for a rejected grace")
	})

	t.Run("ACC-044 the new key authenticates at once while the old key is still valid", func(t *testing.T) {
		t.Parallel()
		var mu sync.Mutex
		keys := map[string]*domain.APIKey{} // by hash
		old := baseKey("key-old")
		old.KeyHash = hashAPIKey("strait_old_key_for_rotation_test_00001")
		old.Scopes = []string{domain.PermissionAll}
		keys[old.KeyHash] = old
		ms := &APIStoreMock{
			GetAPIKeyByIDFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
				mu.Lock()
				defer mu.Unlock()
				for _, k := range keys {
					if k.ID == id {
						c := *k
						return &c, nil
					}
				}
				return nil, store.ErrAPIKeyNotFound
			},
			GetAPIKeyByHashFunc: func(_ context.Context, h string) (*domain.APIKey, error) {
				mu.Lock()
				defer mu.Unlock()
				if k, ok := keys[h]; ok {
					c := *k
					return &c, nil
				}
				return nil, store.ErrAPIKeyNotFound
			},
			GetProjectQuotaFunc: func(_ context.Context, _ store.ProjectScope) (*store.ProjectQuota, error) { return nil, nil },
			CreateAPIKeyFunc: func(_ context.Context, k *domain.APIKey) error {
				mu.Lock()
				defer mu.Unlock()
				k.ID = "key-new"
				keys[k.KeyHash] = k
				return nil
			},
			MarkAPIKeyRotatedFunc: func(_ context.Context, _, newID string, grace time.Time) error {
				mu.Lock()
				defer mu.Unlock()
				old.ReplacedByKeyID = newID
				old.GraceExpiresAt = &grace
				return nil
			},
			TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
			ListJobSecretsFunc: func(_ context.Context, _ store.TenantScope, _ string, _ string, _ int, _ *domain.PageCursor) ([]domain.JobSecret, error) {
				return nil, nil
			},
			AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error { return nil }),
		}
		srv := newTestServer(t, ms, &mockQueue{}, nil)

		out, err := srv.handleRotateAPIKey(rotateCtx(), &RotateAPIKeyInput{KeyID: "key-old", Body: RotateAPIKeyRequest{GracePeriodSecs: 30 * 60}})
		require.NoError(t, err)
		newRaw := out.Body.Key
		require.NotEmpty(t, newRaw)

		assert.NotEqual(t, http.StatusUnauthorized, accKeyCall(srv, newRaw).Code, "the new key works at once")
		assert.NotEqual(t, http.StatusUnauthorized, accKeyCall(srv, "strait_old_key_for_rotation_test_00001").Code, "the old key works inside its grace window")
	})

	t.Run("ACC-045 of two rotations of one key exactly one succeeds and the other is a conflict", func(t *testing.T) {
		t.Parallel()
		var claimed atomic.Bool
		var created atomic.Int32
		ms := &APIStoreMock{
			GetAPIKeyByIDFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
				return baseKey(id), nil
			},
			GetProjectQuotaFunc: func(_ context.Context, _ store.ProjectScope) (*store.ProjectQuota, error) { return nil, nil },
			CreateAPIKeyFunc:    func(_ context.Context, k *domain.APIKey) error { k.ID = "new"; return nil },
			// The store's rotation claims the old key with one conditional update, so a
			// second rotation finds it already replaced.
			MarkAPIKeyRotatedFunc: func(_ context.Context, _, _ string, _ time.Time) error {
				if !claimed.CompareAndSwap(false, true) {
					return store.ErrAPIKeyNotRotatable
				}
				created.Add(1)
				return nil
			},
			AppendAuditEventsFunc: perAuditEvent(func(_ context.Context, _ *domain.AuditEvent) error { return nil }),
		}
		srv := newTestServer(t, ms, nil, nil)

		var ok, conflict, other atomic.Int32
		wg := tasks.New(t)
		for range 8 {
			wg.Go(func() {
				_, err := srv.handleRotateAPIKey(rotateCtx(), &RotateAPIKeyInput{KeyID: "key-1", Body: RotateAPIKeyRequest{GracePeriodSecs: 30 * 60}})
				switch {
				case err == nil:
					ok.Add(1)
				case isHumaStatusError(err, http.StatusConflict):
					conflict.Add(1)
				default:
					other.Add(1)
				}
			})
		}
		wg.Wait()
		assert.Equal(t, int32(1), ok.Load(), "exactly one rotation wins")
		assert.Equal(t, int32(7), conflict.Load(), "every loser gets a typed conflict")
		assert.Zero(t, other.Load())
		assert.Equal(t, int32(1), created.Load(), "one new key exists")
	})

	t.Run("ACC-046 rotating a key that already has a replacement is a conflict and writes no third key", func(t *testing.T) {
		t.Parallel()
		grace := time.Now().Add(time.Hour)
		ms := &APIStoreMock{
			GetAPIKeyByIDFunc: func(_ context.Context, _ store.ProjectScope, id string) (*domain.APIKey, error) {
				k := baseKey(id)
				k.ReplacedByKeyID = "key-second"
				k.GraceExpiresAt = &grace
				return k, nil
			},
			GetProjectQuotaFunc: func(_ context.Context, _ store.ProjectScope) (*store.ProjectQuota, error) { return nil, nil },
			CreateAPIKeyFunc: func(_ context.Context, _ *domain.APIKey) error {
				require.Fail(t, "no third key may be created")
				return nil
			},
		}
		srv := newTestServer(t, ms, nil, nil)
		_, err := srv.handleRotateAPIKey(rotateCtx(), &RotateAPIKeyInput{KeyID: "key-1", Body: RotateAPIKeyRequest{GracePeriodSecs: 30 * 60}})
		require.True(t, isHumaStatusError(err, http.StatusConflict), "got %v", err)
	})
}
