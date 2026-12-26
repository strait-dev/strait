package rest

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"

	"strait/internal/config"
)

func TestCORS_AllowedOrigin_REST133(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:     "test-secret-value",
			JWTSigningKey:      testJWTSigningKey,
			CORSAllowedOrigins: []string{"https://example.com"},
		},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	req.Header.Set("Origin", "https://example.com")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	assert.Equal(t,
		http.StatusOK, w.Code,
	)

	origin := w.Header().Get("Access-Control-Allow-Origin")
	assert.Equal(t,
		"https://example.com",
		origin)
}

func TestCORS_Preflight(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:     "test-secret-value",
			JWTSigningKey:      testJWTSigningKey,
			CORSAllowedOrigins: []string{"https://example.com"},
		},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodOptions, "/v2/jobs", nil)
	req.Header.Set("Origin", "https://example.com")
	req.Header.Set("Access-Control-Request-Method", "POST")
	req.Header.Set("Access-Control-Request-Headers", "Content-Type, Authorization")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	assert.False(t,
		w.Code != http.StatusOK &&
			w.Code !=
				http.StatusNoContent,
	)

	origin := w.Header().Get("Access-Control-Allow-Origin")
	assert.Equal(t,
		"https://example.com",
		origin)

	methods := w.Header().Get("Access-Control-Allow-Methods")
	assert.NotEmpty(t, methods)
}

func TestCORS_WildcardOrigin(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:     "test-secret-value",
			JWTSigningKey:      testJWTSigningKey,
			CORSAllowedOrigins: []string{"*"},
		},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	req.Header.Set("Origin", "https://any-domain.com")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	origin := w.Header().Get("Access-Control-Allow-Origin")
	assert.Equal(t,
		"*", origin)
}

func TestCORS_Credentials(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:       "test-secret-value",
			JWTSigningKey:        testJWTSigningKey,
			CORSAllowedOrigins:   []string{"https://example.com"},
			CORSAllowCredentials: true,
		},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	req.Header.Set("Origin", "https://example.com")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	creds := w.Header().Get("Access-Control-Allow-Credentials")
	assert.Equal(t,
		"true", creds)
}

func TestCORS_NoOriginHeader(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:     "test-secret-value",
			JWTSigningKey:      testJWTSigningKey,
			CORSAllowedOrigins: []string{"https://example.com"},
		},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	origin := w.Header().Get("Access-Control-Allow-Origin")
	assert.Empty(t,
		origin)
}

func TestCORS_ExposedHeaders(t *testing.T) {
	t.Parallel()
	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret:     "test-secret-value",
			JWTSigningKey:      testJWTSigningKey,
			CORSAllowedOrigins: []string{"*"},
		},
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	req.Header.Set("Origin", "https://example.com")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)

	exposed := w.Header().Get("Access-Control-Expose-Headers")
	assert.NotEmpty(t, exposed)
}

// corsProbe sends a simple cross-origin GET and a preflight from origin to a
// server built with cfg, and returns the Access-Control-Allow-Origin of each.
func corsProbe(t *testing.T, cfg *config.Config, origin string) (simple, preflight string) {
	t.Helper()
	cfg.InternalSecret = "test-secret-value"
	cfg.JWTSigningKey = testJWTSigningKey
	srv := NewServer(ServerDeps{
		Config: cfg,
		Store:  &APIStoreMock{},
		Queue:  &mockQueue{},
		PubSub: &mockPublisher{},
	})
	closeOnCleanup(t, srv)

	get := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/health", nil)
	get.Header.Set("Origin", origin)
	getRec := httptest.NewRecorder()
	srv.ServeHTTP(getRec, get)

	pre := httptest.NewRequestWithContext(t.Context(), http.MethodOptions, "/v2/jobs", nil)
	pre.Header.Set("Origin", origin)
	pre.Header.Set("Access-Control-Request-Method", "POST")
	preRec := httptest.NewRecorder()
	srv.ServeHTTP(preRec, pre)

	return getRec.Header().Get("Access-Control-Allow-Origin"), preRec.Header().Get("Access-Control-Allow-Origin")
}

func TestCORS_EmptyListInProductionDeniesEveryOrigin_REST216(t *testing.T) {
	t.Parallel()
	for _, env := range []string{"production", "staging", ""} {
		t.Run("environment="+env, func(t *testing.T) {
			t.Parallel()
			simple, preflight := corsProbe(t, &config.Config{DeploymentEnvironment: env}, "https://evil.example")
			assert.Empty(t, simple, "a simple request gets no allowed origin")
			assert.Empty(t, preflight, "a preflight gets no allowed origin")
		})
	}
}

func TestCORS_EmptyListInDevelopmentKeepsTheOpenDefault_REST217(t *testing.T) {
	t.Parallel()
	for _, env := range []string{"development", "dev", "test"} {
		t.Run("environment="+env, func(t *testing.T) {
			t.Parallel()
			simple, preflight := corsProbe(t, &config.Config{DeploymentEnvironment: env}, "http://localhost:3000")
			assert.Equal(t, "*", simple)
			assert.Equal(t, "*", preflight)
		})
	}
}

func TestCORS_ListedOriginsApplyInEveryEnvironment_REST218(t *testing.T) {
	t.Parallel()
	for _, env := range []string{"production", "development"} {
		t.Run("environment="+env, func(t *testing.T) {
			t.Parallel()
			cfg := &config.Config{DeploymentEnvironment: env, CORSAllowedOrigins: []string{"https://app.example.com"}}

			simple, preflight := corsProbe(t, cfg, "https://app.example.com")
			assert.Equal(t, "https://app.example.com", simple)
			assert.Equal(t, "https://app.example.com", preflight)

			simple, preflight = corsProbe(t, cfg, "https://evil.example")
			assert.Empty(t, simple, "an origin outside the list is refused")
			assert.Empty(t, preflight)
		})
	}
}
