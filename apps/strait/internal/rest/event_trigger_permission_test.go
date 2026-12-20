package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/domain"
)

// TestEventRoutes_PermissionEnforcement verifies that /v2/waits/ routes
// require the correct scopes after the security hardening fix.
// These routes previously had no requirePermission middleware.
//
// Tests use requirePermission middleware directly (not through the full router)
// to isolate permission checks from authentication.

func TestEventRoutes_RequirePermission_ReadRoutes(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	tests := []struct {
		name   string
		scopes []string
		want   int
	}{
		{"jobs:read allows", []string{domain.PermissionJobsRead}, http.StatusOK},
		{"wildcard allows", []string{domain.PermissionAll}, http.StatusOK},
		{"stats:read denied", []string{domain.PermissionStatsRead}, http.StatusForbidden},
		{"jobs:write denied", []string{domain.PermissionJobsWrite}, http.StatusForbidden},
		{"jobs:trigger denied", []string{domain.PermissionJobsTrigger}, http.StatusForbidden},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			handler := srv.requirePermission(domain.PermissionJobsRead)(inner)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/waits/", nil)
			ctx := context.WithValue(r.Context(), ctxScopesKey, tc.scopes)
			ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
			ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:test-key")
			r = r.WithContext(ctx)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			assert.Equal(
				t, tc.want,
				w.Code)
		})
	}
}

func TestEventRoutes_RequirePermission_WriteRoutes(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	tests := []struct {
		name   string
		scopes []string
		want   int
	}{
		{"jobs:write allows", []string{domain.PermissionJobsWrite}, http.StatusOK},
		{"wildcard allows", []string{domain.PermissionAll}, http.StatusOK},
		{"jobs:read denied", []string{domain.PermissionJobsRead}, http.StatusForbidden},
		{"stats:read denied", []string{domain.PermissionStatsRead}, http.StatusForbidden},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			handler := srv.requirePermission(domain.PermissionJobsWrite)(inner)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/waits/purge", nil)
			ctx := context.WithValue(r.Context(), ctxScopesKey, tc.scopes)
			ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
			ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:test-key")
			r = r.WithContext(ctx)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			assert.Equal(
				t, tc.want,
				w.Code)
		})
	}
}

func TestEventRoutes_RequirePermission_TriggerRoutes(t *testing.T) {
	t.Parallel()

	srv := newTestServer(t, &APIStoreMock{}, nil, nil)
	inner := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	tests := []struct {
		name   string
		scopes []string
		want   int
	}{
		{"jobs:trigger allows", []string{domain.PermissionJobsTrigger}, http.StatusOK},
		{"wildcard allows", []string{domain.PermissionAll}, http.StatusOK},
		{"jobs:write denied", []string{domain.PermissionJobsWrite}, http.StatusForbidden},
		{"jobs:read denied", []string{domain.PermissionJobsRead}, http.StatusForbidden},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			handler := srv.requirePermission(domain.PermissionJobsTrigger)(inner)
			r := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/events", strings.NewReader(`{"payload":{}}`))
			r.Header.Set("Content-Type", "application/json")
			ctx := context.WithValue(r.Context(), ctxScopesKey, tc.scopes)
			ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
			ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:test-key")
			r = r.WithContext(ctx)
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			assert.Equal(
				t, tc.want,
				w.Code)
		})
	}
}

// Integration tests using the full router with X-Internal-Secret.

func TestEventRoutes_Integration_InternalSecret_AllowsAll(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, nil, nil)

	routes := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/v2/waits/", ""},
		{http.MethodGet, "/v2/waits/stats", ""},
		{http.MethodPost, "/v2/waits/purge", `{"older_than_days":1}`},
		{http.MethodGet, "/v2/waits/test-key", ""},
		{http.MethodPost, "/v2/waits/test-key/cancel", ""},
		{http.MethodPost, "/v2/events", `{"payload":{}}`},
	}

	for _, route := range routes {
		t.Run(route.method+" "+route.path, func(t *testing.T) {
			t.Parallel()
			var r *http.Request
			if route.body != "" {
				r = httptest.NewRequestWithContext(t.Context(), route.method, route.path, strings.NewReader(route.body))
				r.Header.Set("Content-Type", "application/json")
			} else {
				r = httptest.NewRequestWithContext(t.Context(), route.method, route.path, nil)
			}
			r.Header.Set("X-Internal-Secret", "test-secret-value")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, r)
			assert.False(
				t, w.Code ==
					http.StatusUnauthorized ||
					w.Code ==
						http.
							StatusForbidden,
			)

			// Internal secret bypasses scope checks -- should never get 401 or 403.
		})
	}
}
