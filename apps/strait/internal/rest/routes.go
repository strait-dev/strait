package rest

import (
	"fmt"
	"log/slog"
	"net/http"
	"time"

	sentryhttp "github.com/getsentry/sentry-go/http"
	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/go-chi/httprate"
	"github.com/riandyrn/otelchi"

	"strait/internal/config"
	"strait/internal/debug"
	"strait/internal/telemetry"
)

// corsOriginPolicy returns the origin settings of the CORS middleware. A listed
// origin set is used as it is. An empty list denies every cross-origin request,
// because the middleware treats an empty list as "allow all"; only a
// development or test deployment keeps that open default, so a production
// deployment that forgot CORS_ALLOWED_ORIGINS exposes no browser access.
func corsOriginPolicy(cfg *config.Config) (origins []string, allow func(*http.Request, string) bool) {
	if len(cfg.CORSAllowedOrigins) > 0 || config.IsRelaxedDeploymentEnvironment(cfg.DeploymentEnvironment) {
		return cfg.CORSAllowedOrigins, nil
	}
	return nil, func(*http.Request, string) bool { return false }
}

const defaultRequestTimeout = 30 * time.Second

// Requests per minute and client address that the routes with their own limit
// admit.
const (
	secretWriteRateLimit  = 20
	jobCreateRateLimit    = 30
	bundleRateLimit       = 30
	bulkTriggerRateLimit  = 5
	webhookTestRateLimit  = 5
	rbacWriteRateLimit    = 20
	memberChangeRateLimit = 40
	// An answer to an approval. A person clears an inbox in a minute.
	approvalDecideRateLimit = 60
)

// defaultTriggerRateLimit is the triggers a minute of a server whose config names none.
const defaultTriggerRateLimit = 10

// operations is every operation of the API. Each area adds its own in its routes_<area>.go.
func (s *Server) operations() *Table {
	return s.tableOf(
		s.registerHealth,
		s.registerCLIAuth,
		s.registerOrganizations,
		s.registerProjects,
		s.registerSecrets,
		s.registerEnvironments,
		s.registerUsage,
		s.registerJobs,
		s.registerJobGroups,
		s.registerBundles,
		s.registerRuns,
		s.registerWorkers,
		s.registerWorkflows,
		workflowsAPI{s}.register,
		schedulesAPI{s}.register,
		eventsAPI{s}.register,
		eventTriggersAPI{s}.register,
		webhookSubscriptionsAPI{s}.register,
		projectWebhookSecretAPI{s}.register,
		singleReadsAPI{s}.register,
		projectNameAPI{s}.register,
		s.registerPipelines,
		s.registerDeadLetters,
		s.registerApprovals,
		s.registerDeployments,
		s.registerEventSources,
		s.registerEvents,
		s.registerWebhooks,
		s.registerNotifications,
		s.registerLogDrains,
		s.registerAPIKeys,
		s.registerRBAC,
		s.registerAudit,
		s.registerExport,
		s.registerAnalytics,
		s.registerSDK,
	)
}

// tableOf makes the table of some areas. An entry that leaves something out is a mistake in the program, so it
// stops the server at its start.
func (s *Server) tableOf(areas ...func(*Table)) *Table {
	table := newTable(s)
	for _, add := range areas {
		add(table)
	}
	if err := table.check(); err != nil {
		panic(fmt.Sprintf("the operation table is wrong:\n%v", err))
	}
	return table
}

// routes puts the middleware of every request around the operations, and adds the few routes that are not
// operations: the metrics, the debug pages, the API reference and the discovery files.
//
//nolint:maintidx // The middleware of every request reads as one list, in its order.
func (s *Server) routes() chi.Router {
	mux := chi.NewRouter()
	// Every endpoint registered on r takes only well formed ids in its path.
	var r chi.Router = idCheckedRouter{Router: mux, check: s.requireUUIDPath}
	corsOrigins, corsOriginFunc := corsOriginPolicy(s.config)
	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:  corsOrigins,
		AllowOriginFunc: corsOriginFunc,
		AllowedMethods:  []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"},
		AllowedHeaders:  []string{"Accept", "Authorization", "Content-Type", "X-Idempotency-Key", "Idempotency-Key", "Traceparent", "Tracestate", "Sentry-Trace", "Baggage"},
		ExposedHeaders: []string{
			"Link", "X-Request-Id", "X-API-Version",
			headerUsageMeter, headerUsageLimit, headerUsageRemaining, headerUsageReset,
		},
		AllowCredentials: s.config.CORSAllowCredentials,
		MaxAge:           300,
	}))
	r.Use(s.securityHeaders)
	r.NotFound(notFoundHandler)
	r.MethodNotAllowed(methodNotAllowedHandler(mux))

	r.Use(sanitizeRequestID)
	r.Use(chimw.RequestID)
	r.Use(otelchi.Middleware("strait", otelchi.WithChiRoutes(mux), otelchi.WithPropagators(telemetry.EdgePropagator())))
	r.Use(s.attachAuditContext)
	r.Use(s.requestLogger)
	r.Use(s.requestMetrics)
	sentryHandler := sentryhttp.New(sentryhttp.Options{
		Repanic:         true,
		WaitForDelivery: false,
	})
	r.Use(sentryHandler.Handle)
	r.Use(s.sentryScope)
	r.Use(chimw.Recoverer)
	r.Use(apiVersionHeader)
	r.Use(markTriggers)
	if s.dbGates.api != nil {
		r.Use(s.dbBackpressure)
	}
	requestTimeout := s.config.RequestTimeout
	if requestTimeout <= 0 {
		requestTimeout = defaultRequestTimeout
	}
	if s.config.RateLimitRequests > 0 {
		globalRateLimit := httprate.LimitBy(
			s.config.RateLimitRequests,
			s.config.RateLimitWindow,
			s.rateLimitKeyByCaller,
		)
		r.Use(func(next http.Handler) http.Handler {
			limited := globalRateLimit(next)
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if isOperationalHealthPath(r.URL.Path) {
					next.ServeHTTP(w, r)
					return
				}
				limited.ServeHTTP(w, r)
			})
		})
	}

	table := s.operations()
	s.openAPI = table.openAPI()

	if s.metricsHandler != nil {
		r.Group(func(r chi.Router) {
			r.Use(s.internalSecretAuth)
			r.Handle("/metrics", s.metricsHandler)
		})
	}

	if profilingAPIEnabled(s.config) {
		r.Group(func(r chi.Router) {
			s.mountProfilingRoutes(r)
		})
	}

	if s.config.DebugStatsviz {
		slog.Warn("statsviz debug endpoints enabled at /debug/statsviz/ -- disable in production")
		r.Group(func(r chi.Router) {
			r.Use(s.internalSecretAuth)
			debug.MountDebugRoutes(r)
		})
	}

	table.mount(r, requestTimeout)

	// API Reference
	r.Get("/reference", s.handleAPIReference)
	r.Get("/reference/openapi.json", s.handleOpenAPISpec)
	r.With(s.instanceSecretAuth).Get("/reference/instance-openapi.json", s.handleInstanceOpenAPISpec)
	r.Get("/reference/openapi.yaml", http.RedirectHandler("/reference/openapi.json", http.StatusMovedPermanently).ServeHTTP)

	// SDK configuration schema, served publicly so IDEs and SDK CI can fetch it.
	r.Get("/schemas/v1/strait.json", s.handleStraitJSONSchema)

	// Agent discovery (RFC 9728 OAuth Protected Resource Metadata).
	r.Get("/.well-known/oauth-protected-resource", s.handleOAuthProtectedResource)
	return mux
}

func isOperationalHealthPath(path string) bool {
	return path == "/health" || path == "/health/ready"
}
