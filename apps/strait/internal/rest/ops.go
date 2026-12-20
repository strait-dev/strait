package rest

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/leonardomso/tick"
	"github.com/redis/go-redis/v9"

	"strait/internal/config"
	"strait/internal/health"
	"strait/internal/ratelimit"
)

// OpsHandlerDeps is what the endpoints of the ops listener read.
type OpsHandlerDeps struct {
	Config         *config.Config
	HealthRegistry *health.Registry
	MetricsHandler http.Handler
	RedisClient    *redis.Client
	Version        string
	// TaskHook is the one of ServerDeps.
	TaskHook *tick.Hook
}

// The states of an ops handler, in the only order they follow.
const (
	opsStarting int32 = iota
	opsServing
	opsDraining
)

// OpsHandler serves GET /livez, /readyz and /metrics for a process that has no
// HTTP API. Its readiness verdict is the one of /health/ready, and its metrics
// sit behind the same internal secret and lockout as the API's. It carries no
// other route.
type OpsHandler struct {
	router chi.Router
	server *Server
	state  atomic.Int32
}

// NewOpsHandler returns a handler that is not ready until SetReady is called.
// Close ends its health samples.
func NewOpsHandler(deps OpsHandlerDeps) *OpsHandler {
	s := &Server{
		config:         deps.Config,
		authLimiter:    ratelimit.NewAuthLimiter(deps.RedisClient, deps.RedisClient != nil),
		trustedProxies: parseTrustedProxies(deps.Config.TrustedProxies),
		version:        deps.Version,
		startedAt:      time.Now(),
		taskHook:       deps.TaskHook,
	}
	if deps.HealthRegistry != nil {
		s.healthSampler = startHealthSampler(s.taskContext(), deps.HealthRegistry, deps.Config)
	}
	h := &OpsHandler{router: chi.NewRouter(), server: s}

	h.router.Use(sanitizeRequestID)
	h.router.Use(chimw.RequestID)
	h.router.Use(s.securityHeaders)
	h.router.Use(chimw.Recoverer)
	h.router.NotFound(notFoundHandler)
	h.router.Get("/livez", h.livez)
	h.router.Get("/readyz", h.readyz)
	if deps.MetricsHandler != nil {
		h.router.Method(http.MethodGet, "/metrics", s.requireInternalSecret(deps.MetricsHandler))
	}
	return h
}

func (h *OpsHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) { h.router.ServeHTTP(w, r) }

// SetReady lets /readyz answer with the health verdict. It does not undo a Drain.
func (h *OpsHandler) SetReady() { h.state.CompareAndSwap(opsStarting, opsServing) }

// Drain makes /readyz refuse for good, so a load balancer stops sending work
// while the process finishes what it has.
func (h *OpsHandler) Drain() { h.state.Store(opsDraining) }

// Close ends the health samples.
func (h *OpsHandler) Close() {
	if h.server.healthSampler != nil {
		h.server.healthSampler.Stop()
	}
}

// livez says the process runs. It reads no dependency and no drain state: a slow
// database or a drain must never get the process killed.
func (h *OpsHandler) livez(w http.ResponseWriter, _ *http.Request) {
	respondJSON(w, http.StatusOK, map[string]string{fieldStatus: "ok"})
}

func (h *OpsHandler) readyz(w http.ResponseWriter, r *http.Request) {
	switch h.state.Load() {
	case opsStarting:
		respondJSON(w, http.StatusServiceUnavailable, map[string]string{fieldStatus: "starting"})
	case opsDraining:
		respondJSON(w, http.StatusServiceUnavailable, map[string]string{fieldStatus: "draining"})
	default:
		h.server.handleHealthReady(w, r)
	}
}
