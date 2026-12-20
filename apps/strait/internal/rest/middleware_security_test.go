//nolint:testifylint // handler assertions run inside HTTP handlers
package rest

import (
	"crypto/tls"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSecurityHeaders_REST131(t *testing.T) {
	t.Parallel()
	handler := (&Server{}).securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	t.Run("sets all security headers", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		expected := map[string]string{
			"X-Content-Type-Options":            "nosniff",
			"X-Frame-Options":                   "DENY",
			"X-XSS-Protection":                  "0",
			"Content-Security-Policy":           "default-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
			"Referrer-Policy":                   "no-referrer",
			"Permissions-Policy":                "camera=(), microphone=(), geolocation=(), payment=()",
			"X-Permitted-Cross-Domain-Policies": "none",
			"Cross-Origin-Resource-Policy":      "same-origin",
		}

		for header, want := range expected {
			got := rec.Header().Get(header)
			assert.Equal(t,
				want, got)
		}
	})

	t.Run("no HSTS on plain HTTP", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Empty(t,
			rec.Header().Get("Strict-Transport-Security"))
	})

	t.Run("HSTS set on TLS", func(t *testing.T) {
		t.Parallel()
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		req.TLS = &tls.ConnectionState{}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)

		want := "max-age=63072000; includeSubDomains"
		assert.Equal(t,
			want, rec.Header().Get("Strict-Transport-Security"))
	})

	t.Run("no HSTS via X-Forwarded-Proto from untrusted peer", func(t *testing.T) {
		t.Parallel()
		// Regression guard: a spoofed X-Forwarded-Proto from an untrusted direct
		// peer (no trusted proxies configured) must NOT induce HSTS.
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		req.Header.Set("X-Forwarded-Proto", "https")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		assert.Empty(t, rec.Header().Get("Strict-Transport-Security"))
	})

	t.Run("HSTS via X-Forwarded-Proto from trusted proxy", func(t *testing.T) {
		t.Parallel()
		_, cidr, err := net.ParseCIDR("192.0.2.0/24") // httptest RemoteAddr is 192.0.2.1
		require.NoError(t, err)
		srv := &Server{trustedProxies: []net.IPNet{*cidr}}
		trustedHandler := srv.securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}))
		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
		req.Header.Set("X-Forwarded-Proto", "https")
		rec := httptest.NewRecorder()
		trustedHandler.ServeHTTP(rec, req)
		assert.NotEmpty(t, rec.Header().Get("Strict-Transport-Security"))
	})
}

func TestSecurityHeaders_StripsServerHeader_REST132(t *testing.T) {
	t.Parallel()
	// Simulate a reverse proxy that sets a Server header.
	handler := (&Server{}).securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Server", "Fly/58128dbb4 (2026-03-25)")
		w.WriteHeader(http.StatusOK)
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	assert.Empty(t,
		rec.Header().Get("Server"))
}

func TestSecurityHeaders_StripsServerHeaderOnImplicitWrite(t *testing.T) {
	t.Parallel()
	handler := (&Server{}).securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Server", "Fly/58128dbb4 (2026-03-25)")
		_, _ = w.Write([]byte("ok"))
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	assert.Empty(t,
		rec.Header().Get("Server"))
}

func TestSecurityHeaders_StripsFingerprintingHeaders(t *testing.T) {
	t.Parallel()
	handler := (&Server{}).securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("X-Powered-By", "Express")
		w.Header().Set("X-Aspnet-Version", "4.0")
		w.WriteHeader(http.StatusOK)
	}))
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	handler.ServeHTTP(rec, req)

	require.Empty(t, rec.Header().Get("X-Powered-By"))
	require.Empty(t, rec.Header().Get("X-Aspnet-Version"))
}

func TestSecurityHeaders_StripsServerHeaderOnFlush(t *testing.T) {
	t.Parallel()
	handler := (&Server{}).securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Server", "Fly/58128dbb4 (2026-03-25)")
		flusher, ok := w.(http.Flusher)
		assert.True(t,
			ok)

		flusher.Flush()
	}))

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	assert.Empty(t,
		rec.Header().Get("Server"))
	require.True(t,
		rec.Flushed)
}

func TestSecurityHeaders_ReleasesWriterAfterPanic(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	first := httptest.NewRecorder()
	panicking := srv.securityHeaders(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))
	func() {
		defer func() {
			require.NotNil(t, recover())
		}()
		panicking.ServeHTTP(first, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	}()

	second := httptest.NewRecorder()
	handler := srv.securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		unwrapper, ok := w.(interface {
			Unwrap() http.ResponseWriter
		})
		assert.True(t, ok)
		assert.NotSame(t, first, unwrapper.Unwrap())
		w.WriteHeader(http.StatusNoContent)
	}))
	handler.ServeHTTP(second, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

	require.Equal(t, http.StatusNoContent, second.Code)
	assert.Equal(t, "nosniff", second.Header().Get("X-Content-Type-Options"))
}

func TestSecurityHeadersWriterTracksStatusAndBytes(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	handler := srv.securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ww, ok := w.(chimw.WrapResponseWriter)
		require.True(t, ok)
		w.WriteHeader(http.StatusCreated)
		n, err := w.Write([]byte("abc"))
		require.NoError(t, err)
		require.Equal(t, 3, n)
		require.Equal(t, http.StatusCreated, ww.Status())
		require.Equal(t, 3, ww.BytesWritten())
	}))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	require.Equal(t, http.StatusCreated, rec.Code)
	require.Equal(t, "abc", rec.Body.String())
}

func TestSecurityHeadersWriterReleasesTrackingStateAfterRequest(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	handler := srv.securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
		_, _ = w.Write([]byte("failed"))
	}))
	handler.ServeHTTP(httptest.NewRecorder(), httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

	next := srv.securityHeaders(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		ww, ok := w.(chimw.WrapResponseWriter)
		require.True(t, ok)
		require.Equal(t, 0, ww.Status())
		require.Equal(t, 0, ww.BytesWritten())
		w.WriteHeader(http.StatusNoContent)
	}))
	rec := httptest.NewRecorder()
	next.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))
	require.Equal(t, http.StatusNoContent, rec.Code)
}

func TestRequestLoggerReusesSecurityHeadersWriter(t *testing.T) {
	t.Parallel()

	srv := &Server{}
	var reused bool
	handler := srv.securityHeaders(srv.requestLogger(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, reused = w.(*serverHeaderStripper)
		w.WriteHeader(http.StatusNoContent)
	})))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil))

	require.True(t, reused)
	require.Equal(t, http.StatusNoContent, rec.Code)
}

func TestRequestIsHTTPS(t *testing.T) {
	t.Parallel()
	_, trustedCIDR, err := net.ParseCIDR("192.0.2.0/24") // httptest RemoteAddr is 192.0.2.1
	require.NoError(t, err)
	noProxy := &Server{}
	withProxy := &Server{trustedProxies: []net.IPNet{*trustedCIDR}}

	tests := []struct {
		name string
		srv  *Server
		req  *http.Request
		want bool
	}{
		{"nil request", noProxy, nil, false},
		{"plain HTTP", noProxy, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), false},
		{"TLS connection", noProxy, func() *http.Request {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.TLS = &tls.ConnectionState{}
			return r
		}(), true},
		{"X-Forwarded-Proto https from untrusted peer", noProxy, func() *http.Request {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.Header.Set("X-Forwarded-Proto", "https")
			return r
		}(), false},
		{"X-Forwarded-Proto https from trusted proxy", withProxy, func() *http.Request {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.Header.Set("X-Forwarded-Proto", "https")
			return r
		}(), true},
		{"X-Forwarded-Proto http from trusted proxy", withProxy, func() *http.Request {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.Header.Set("X-Forwarded-Proto", "http")
			return r
		}(), false},
		{"X-Forwarded-Proto rightmost of several lines", withProxy, func() *http.Request {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.Header.Add("X-Forwarded-Proto", "https")
			r.Header.Add("X-Forwarded-Proto", "http")
			return r
		}(), false},
		{"X-Forwarded-Proto rightmost of comma list", withProxy, func() *http.Request {
			r := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			r.Header.Set("X-Forwarded-Proto", "https, http")
			return r
		}(), false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t,
				tt.want, tt.srv.requestIsHTTPS(tt.req))
		})
	}
}
