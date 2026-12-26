package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func listExpiring(t *testing.T, ms *APIStoreMock, query string, scopes ...string) *httptest.ResponseRecorder {
	t.Helper()
	srv := newTestServer(t, ms, nil, nil)
	w := httptest.NewRecorder()
	srv.requirePermission(domain.PermissionAPIKeysManage)(TypedHandler(srv, http.StatusOK, srv.handleListAPIKeys)).
		ServeHTTP(w, httptest.NewRequestWithContext(scopedCallerCtx(t.Context(), scopes...), http.MethodGet, "/v2/api-keys"+query, nil))
	return w
}

func scopedCallerCtx(ctx context.Context, scopes ...string) context.Context {
	ctx = context.WithValue(ctx, ctxProjectIDKey, "proj-1")
	ctx = context.WithValue(ctx, ctxScopesKey, scopes)
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	return context.WithValue(ctx, ctxActorIDKey, "apikey:test")
}

func TestListAPIKeys_ExpiresWithinDays_ACC036(t *testing.T) {
	t.Parallel()

	t.Run("ACC-036 only the keys that end are listed, with the time they end", func(t *testing.T) {
		t.Parallel()
		expiry := time.Now().Add(10 * 24 * time.Hour).UTC().Truncate(time.Second)
		var days int
		w := listExpiring(t, &APIStoreMock{
			ListAPIKeysExpiringSoonFunc: func(_ context.Context, _ string, withinDays int) ([]domain.APIKey, error) {
				days = withinDays
				return []domain.APIKey{
					{ID: "key-1", Name: "ends", KeyPrefix: "strait_xyz", ExpiresAt: &expiry, CreatedAt: time.Now()},
					{ID: "key-2", Name: "never ends", KeyPrefix: "strait_abc", CreatedAt: time.Now()},
				}, nil
			},
		}, "?expires_within_days=30", domain.PermissionAPIKeysManage)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())

		var page Page[APIKey]
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &page))
		require.Len(t, page.Data, 1)
		assert.Equal(t, "key-1", page.Data[0].ID)
		require.NotNil(t, page.Data[0].ExpiresAt)
		assert.True(t, expiry.Equal(*page.Data[0].ExpiresAt))
		assert.False(t, page.HasMore)
		assert.Equal(t, 30, days)
	})

	t.Run("ACC-036 a window out of range is refused before the store is read", func(t *testing.T) {
		t.Parallel()
		for _, query := range []string{"?expires_within_days=-1", "?expires_within_days=366", "?expires_within_days=999", "?expires_within_days=30&cursor=abc"} {
			w := listExpiring(t, &APIStoreMock{}, query, domain.PermissionAPIKeysManage)
			assert.Equal(t, http.StatusBadRequest, w.Code, "%s: %s", query, w.Body.String())
		}
	})

	t.Run("ACC-036 the list needs the permission to manage keys", func(t *testing.T) {
		t.Parallel()
		w := listExpiring(t, &APIStoreMock{}, "?expires_within_days=30", domain.PermissionJobsRead)
		assert.Equal(t, http.StatusForbidden, w.Code)
	})
}
