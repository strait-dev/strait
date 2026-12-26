package rest

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/debug"
	"strait/internal/ratelimit"
	"strait/internal/telemetry"
)

const pprofAuthKind = "profiling"

// maxProfilingRequestsPerMinute caps authenticated profiling requests per client
// IP so a secret-holder cannot sustain unbounded back-to-back profiles.
const maxProfilingRequestsPerMinute = 30

type ProfilingHandlerDeps struct {
	Config      *config.Config
	RedisClient *redis.Client
	Metrics     *telemetry.Metrics
	Version     string
}

func NewProfilingHandler(deps ProfilingHandlerDeps) http.Handler {
	cfg := deps.Config
	if cfg == nil {
		cfg = &config.Config{}
	}
	if !cfg.ProfilingEnabled {
		return chi.NewRouter()
	}

	s := &Server{
		config:      cfg,
		metrics:     deps.Metrics,
		authLimiter: ratelimit.NewAuthLimiter(deps.RedisClient, deps.RedisClient != nil),
		version:     deps.Version,
		startedAt:   time.Now(),
	}
	s.trustedProxies = parseTrustedProxies(cfg.TrustedProxies)
	s.profilingAllowedCIDRs = parseTrustedProxies(cfg.ProfilingAllowedCIDRs)
	return s.profilingRouter()
}

func (s *Server) profilingRouter() chi.Router {
	r := chi.NewRouter()
	s.mountProfilingRoutes(r)
	return r
}

func (s *Server) mountProfilingRoutes(r chi.Router) {
	r.Use(s.pprofAccessRecorder)
	r.Use(s.profilingAuth)
	r.Use(s.profilingCIDRAllowlist)
	r.Use(s.pprofProfileStartLogger)
	debug.MountPprofRoutes(r)
}

func (s *Server) profilingAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clientIP := clientIPFromRequest(r, s.trustedProxies)
		check := s.authLimiter.CheckScoped(r.Context(), clientIP, ratelimit.AuthScopeProfiling)
		if check.Blocked {
			recordAuthDecision(r.Context(), pprofAuthKind, "throttled")
			recordAuthRateLimitThrottled(r.Context(), pprofAuthKind)
			w.Header().Set(headerRetryAfter, strconv.Itoa(int(check.RetryAfter.Seconds())))
			respondError(w, r, http.StatusTooManyRequests, ratelimit.BlockedError(check.RetryAfter))
			return
		}

		expectedSecret := s.config.ProfilingSecret
		if expectedSecret == "" {
			expectedSecret = s.config.InternalSecret
		}

		secret := internalSecretFromRequest(r)
		if secret == "" || !crypto.ConstantTimeEqualString(secret, expectedSecret) {
			s.authLimiter.RecordFailureScoped(r.Context(), clientIP, ratelimit.AuthScopeProfiling)
			recordAuthDecision(r.Context(), pprofAuthKind, fieldFailure)
			respondError(w, r, http.StatusUnauthorized, "invalid or missing profiling secret")
			return
		}

		s.authLimiter.SucceedScoped(r.Context(), clientIP, ratelimit.AuthScopeProfiling, check)
		recordAuthDecision(r.Context(), pprofAuthKind, fieldSuccess)

		// Throttle authenticated profiling too. Auth-failure lockout does not
		// bound a secret-holder who issues unbounded back-to-back profiles; the
		// CPU profiler is a singleton and each profile imposes continuous
		// overhead, so cap the per-IP request rate as well. A limit that cannot
		// be counted refuses: the management listener, which has no request
		// limit and is not exposed by default, still serves during an outage.
		if s.rateLimiter != nil {
			res, rlErr := s.rateLimiter.AllowStrict(r.Context(), "profiling:"+clientIP, maxProfilingRequestsPerMinute, time.Minute)
			if rlErr != nil {
				slog.ErrorContext(r.Context(), "profiling rate limiter error, failing closed", fieldError, rlErr)
				respondError(w, r, http.StatusServiceUnavailable, "rate limit service unavailable")
				return
			}
			if !res.Allowed {
				recordAuthDecision(r.Context(), pprofAuthKind, "throttled")
				recordAuthRateLimitThrottled(r.Context(), pprofAuthKind)
				w.Header().Set(headerRetryAfter, "60")
				respondError(w, r, http.StatusTooManyRequests, "profiling request rate limit exceeded")
				return
			}
		}

		ctx := context.WithValue(r.Context(), ctxInternalCallerKey, true)
		s.serveAuthenticated(next, w, r.WithContext(ctx))
	})
}

func (s *Server) profilingCIDRAllowlist(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if len(s.profilingAllowedCIDRs) == 0 {
			next.ServeHTTP(w, r)
			return
		}

		clientIP := clientIPFromRequest(r, s.trustedProxies)
		if !ipInNets(clientIP, s.profilingAllowedCIDRs) {
			respondError(w, r, http.StatusForbidden, "profiling access denied")
			return
		}

		next.ServeHTTP(w, r)
	})
}

func (s *Server) pprofAccessRecorder(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		ww := chimw.NewWrapResponseWriter(w, r.ProtoMajor)
		next.ServeHTTP(ww, r)

		status := ww.Status()
		if status == 0 {
			status = http.StatusOK
		}
		endpoint := pprofEndpointName(r.URL.Path)
		if endpoint != wordUnknown && s.metrics != nil && s.metrics.PprofRequests != nil {
			s.metrics.PprofRequests.Add(r.Context(), 1, metric.WithAttributes(
				attribute.String("endpoint", endpoint),
				attribute.String(fieldStatus, strconv.Itoa(status)),
			))
		}

		attrs := []any{
			fieldMethod, r.Method,
			fieldPath, r.URL.Path,
			"endpoint", endpoint,
			fieldStatus, status,
			"duration_ms", time.Since(start).Milliseconds(),
			"remote_ip", clientIPFromRequest(r, s.trustedProxies),
			fieldRequestID, chimw.GetReqID(r.Context()),
		}
		if status >= http.StatusBadRequest {
			slog.Warn("pprof access denied", attrs...)
			return
		}
		if endpoint == fieldProfile {
			slog.Info("pprof profile completed", attrs...)
		}
	})
}

func (s *Server) pprofProfileStartLogger(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if pprofEndpointName(r.URL.Path) == fieldProfile {
			slog.Info("pprof profile started",
				fieldMethod, r.Method,
				fieldPath, r.URL.Path,
				"remote_ip", clientIPFromRequest(r, s.trustedProxies),
				fieldRequestID, chimw.GetReqID(r.Context()),
			)
		}
		next.ServeHTTP(w, r)
	})
}

func pprofEndpointName(path string) string {
	switch path {
	case "/debug/pprof/profile":
		return fieldProfile
	case "/debug/pprof/allocs":
		return "allocs"
	case "/debug/pprof/goroutine":
		return "goroutine"
	case "/debug/pprof/mutex":
		return "mutex"
	case "/debug/pprof/block":
		return "block"
	default:
		return wordUnknown
	}
}

func profilingAPIEnabled(cfg *config.Config) bool {
	if cfg == nil || !cfg.ProfilingEnabled {
		return false
	}
	if cfg.ProfilingManagementEnabled && !cfg.ProfilingAPIEnabled {
		return false
	}
	return cfg.ProfilingAPIEnabled || !cfg.ProfilingManagementEnabled
}
