package api

import (
	"bytes"
	"compress/gzip"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/danielgtaylor/huma/v2/adapters/humachi"
	sentryhttp "github.com/getsentry/sentry-go/http"
	"github.com/go-chi/chi/v5"
	chimw "github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"
	"github.com/go-chi/httprate"
	"github.com/riandyrn/otelchi"

	"strait/internal/config"
	"strait/internal/debug"
	"strait/internal/domain"
	"strait/internal/telemetry"
)

// cachedOpenAPIOnce ensures Huma operation registration and OpenAPI spec
// generation happen exactly once per process. The Huma API and serialized
// spec are identical for every server instance (they depend only on handler
// types and metadata, not on per-request state), so registering 257
// operations on every NewServer call is pure waste -- especially under the
// race detector where ~300 test servers amplify the cost.
var (
	cachedOpenAPIOnce  sync.Once
	cachedHumaSpec     []byte
	cachedHumaSpecGzip []byte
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
	seedRolesRateLimit    = 5
	// An answer to an approval. A person clears an inbox in a minute.
	approvalDecideRateLimit = 60
)

//nolint:maintidx // The route table carries the permissions and rate limits and reads as one list.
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
			"Link", "X-Request-Id", "X-API-Version", "X-Strait-Plan",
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
			s.rateLimitKeyByIP,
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

	triggerRateLimitRequests := s.config.TriggerRateLimitRequests
	if triggerRateLimitRequests <= 0 {
		triggerRateLimitRequests = 10
	}
	triggerRateLimitWindow := s.config.TriggerRateLimitWindow
	if triggerRateLimitWindow <= 0 {
		triggerRateLimitWindow = time.Minute
	}

	// rateLimit returns a rate limiting middleware when rate limiting is enabled,
	// otherwise a no-op. Rate limiting is considered enabled when either the
	// global limiter (RateLimitRequests) or the trigger-specific limiter
	// (TriggerRateLimitRequests) is configured, so that per-route limits always
	// apply in production but can be disabled entirely in tests by zeroing both.
	rateLimitEnabled := s.config.RateLimitRequests > 0 || s.config.TriggerRateLimitRequests > 0
	// routeLimitMultiplier is 1 in every deployment; config.Load refuses a larger value outside
	// development and test, where a suite that shares one address needs the room.
	routeLimitMultiplier := max(s.config.RouteRateLimitMultiplier, 1)
	rateLimit := func(requests int, window time.Duration) func(http.Handler) http.Handler {
		if !rateLimitEnabled {
			return func(next http.Handler) http.Handler { return next }
		}
		requests *= routeLimitMultiplier
		// Use the trusted-proxy-aware key func instead of httprate's
		// LimitByIP, which keys on r.RemoteAddr only. Behind a load
		// balancer that's the LB's address, so all traffic shares one
		// bucket, and any legitimate burst from a single user can drag
		// the whole tenant pool over the limit. rateLimitKeyByIP walks
		// X-Forwarded-For across trusted proxies the same way realIP
		// does for auth-lockout accounting.
		return httprate.LimitBy(
			requests,
			window,
			s.rateLimitKeyByIP,
		)
	}

	triggerLimit := rateLimit(triggerRateLimitRequests, triggerRateLimitWindow)
	bulkTriggerLimit := rateLimit(bulkTriggerRateLimit, time.Minute)

	// Initialize Huma API for auto-generated OpenAPI documentation.
	// Registration is expensive (257 operations via reflection) so we do it
	// once per process via sync.Once. The spec is identical for every server
	// since it depends only on handler types, not runtime state.
	cachedOpenAPIOnce.Do(func() {
		// Replace Huma's default RFC 9457 ErrorModel with the Strait
		// ErrorResponse envelope. Must run before huma.Register calls so
		// the generated spec references the correct error schema.
		installHumaErrorOverride()

		humaConfig := huma.DefaultConfig("Strait API", "1.0.0")
		humaConfig.Info.Description = "Production-grade job orchestration platform for background jobs and pipelines."
		humaConfig.Servers = []*huma.Server{
			{URL: "http://localhost:8080", Description: "Local self-hosted instance"},
		}
		humaConfig.Components.SecuritySchemes = map[string]*huma.SecurityScheme{
			securitySchemeBearer: {
				Type:         "http",
				Scheme:       "bearer",
				Description:  "API key passed as Bearer token. A dashboard session token is also accepted; it acts in the project it names unless X-Project-Id names another the person belongs to.",
				BearerFormat: "strait_...",
			},
			"internalSecret": {
				Type:        "apiKey",
				In:          "header",
				Name:        "X-Internal-Secret",
				Description: "Internal service-to-service authentication",
			},
		}
		humaConfig.DocsPath = ""
		humaConfig.OpenAPIPath = ""
		humaRouter := chi.NewRouter()
		api := humachi.New(humaRouter, humaConfig)
		registerAllTypedOps(api, s)
		s.registerHumaOperations(api)
		cachedHumaSpec, _ = api.OpenAPI().MarshalJSON()
		cachedHumaSpecGzip = gzipBytes(cachedHumaSpec)
	})
	s.cachedOpenAPISpec = cachedHumaSpec
	s.cachedOpenAPISpecGzip = cachedHumaSpecGzip

	r.Get("/health", s.handleHealth)
	r.Get("/health/ready", s.handleHealthReady)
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

	// CLI device authorization endpoints (no auth required).
	r.Route("/v1/cli/auth", func(r chi.Router) {
		r.Use(requireJSONAccept)
		r.Use(requireJSONContentType)
		r.Use(rateLimit(cliAuthRateLimitRequests, cliAuthRateLimitWindow))
		r.Use(requestTimeoutMiddleware(requestTimeout))
		r.Post("/device-code", TypedHandler(s, http.StatusOK, s.handleDeviceCode))
		r.Post("/token", TypedHandler(s, http.StatusOK, s.handleDeviceToken))
	})

	// SSE stream route with query-param token auth for browser EventSource clients.
	// Placed before the main /v1 group so sseTokenAuth runs before apiKeyOrSecretAuth.
	r.Route("/v1/events/{eventKey}/stream", func(r chi.Router) {
		r.Use(s.sseTokenAuth)
		r.Use(s.apiKeyOrSecretAuth)
		// Stamp the project context so PostgreSQL RLS is active for the
		// resolveEventTriggerByKey lookups in the handler, matching the other SSE
		// routes. Without it the stream relied on application-level filtering only.
		r.Use(s.projectContextMiddleware)
		r.Use(s.projectRateLimit)
		r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", s.handleEventTriggerStream)
	})

	// Run stream route without timeout middleware so SSE connections stay open.
	r.Route("/v1/runs/{runID}/stream", func(r chi.Router) {
		r.Use(s.sseTokenAuth)
		r.Use(s.apiKeyOrSecretAuth)
		r.Use(s.projectContextMiddleware)
		r.Use(s.projectRateLimit)
		r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/", s.handleRunStream)
		// Worker-mode log streaming: subscribes to worker:log:<runID> pub/sub channel.
		r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/logs", s.handleRunLogStream)
		// Run chunk streaming. Mounted here (not in /v1) so the response
		// writer remains a Flusher and the JSON Accept gate does not refuse
		// text/event-stream callers.
		r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/chunks", s.handleRunChunkStream)
	})

	// The payload and the result of a run as files. Outside /v1, whose transaction, time limit and JSON
	// Accept gate do not fit the streaming of a large value.
	r.Group(func(r chi.Router) {
		r.Use(s.apiKeyOrSecretAuth)
		r.Use(s.projectContextMiddleware)
		r.Use(s.projectRateLimit)
		r.Use(s.requirePermission(domain.ScopeRunsRead))
		r.Get("/v1/runs/{runID}/payload", s.handleReadRunPayload)
		r.Get("/v1/runs/{runID}/result", s.handleReadRunResult)
	})

	// The debug bundle of a run, which is written as it is read. Outside /v1, whose transaction keeps the
	// whole answer in memory.
	r.Group(func(r chi.Router) {
		r.Use(requireJSONAccept)
		r.Use(s.supportKeyFirst)
		r.Use(s.apiKeyOrSecretAuth)
		r.Use(s.projectContextMiddleware)
		r.Use(s.projectRateLimit)
		r.Use(s.usageHeaders)
		r.Use(s.requirePermission(domain.ScopeRunsRead))
		r.Get("/v1/runs/{runID}/debug-bundle", s.handleReadDebugBundle)
	})

	// Project activity stream (SSE, no timeout -- connections stay open).
	r.Route("/v1/projects/{projectID}/activity/stream", func(r chi.Router) {
		r.Use(s.sseTokenAuth)
		r.Use(s.apiKeyOrSecretAuth)
		r.Use(s.projectContextMiddleware)
		r.Use(s.projectRateLimit)
		r.With(s.requireActivityStreamPermissions).Get("/", s.handleProjectActivityStream)
	})

	// Org-scoped cross-project query routes.
	r.Route("/v1/organizations/{orgID}", func(r chi.Router) {
		r.Use(s.apiKeyOrSecretAuth)
		r.Use(requireJSONAccept)
		r.Use(requireJSONContentType)
		r.Use(s.projectRateLimit)
		r.Use(s.rlsTxMiddleware)
		r.Use(requestTimeoutMiddleware(requestTimeout))
		r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/runs", TypedHandler(s, http.StatusOK, s.handleListOrgRuns))
		r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/jobs", TypedHandler(s, http.StatusOK, s.handleListOrgJobs))
		r.With(s.requireInternalSecretMiddleware).Put("/members", TypedHandler(s, http.StatusOK, s.handleSyncOrgMembers))
		r.With(s.requireInternalSecretMiddleware).Put("/members/{userID}", TypedHandler(s, http.StatusNoContent, s.handleAddOrgMember))
		r.With(s.requireInternalSecretMiddleware).Delete("/members/{userID}", TypedHandler(s, http.StatusNoContent, s.handleRemoveOrgMember))
		r.With(s.requireOrgBudget(domain.ScopeProjectsRead)).Get("/cost-budgets", TypedHandler(s, http.StatusOK, s.handleListOrgCostBudgets))
		r.With(s.requireOrgBudget(domain.ScopeProjectsManage)).Put("/cost-budgets", TypedHandler(s, http.StatusOK, s.handlePutOrgCostBudget))
		r.With(s.requireOrgBudget(domain.ScopeProjectsManage)).Delete("/cost-budgets/{budgetID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteOrgCostBudget))
		r.With(s.requireOrgBudget(domain.ScopeProjectsManage)).Put("/cost-budget-timezone", TypedHandler(s, http.StatusOK, s.handlePutOrgCostTimezone))
	})

	r.Route("/v1", func(r chi.Router) {
		r.Use(s.apiKeyOrSecretAuth)
		r.Use(requireJSONAccept)
		r.Use(requireJSONContentType)
		r.Use(s.projectRateLimit)
		r.Use(s.usageHeaders)
		r.Use(s.storeLargePayloads(triggerLimit, bulkTriggerLimit))
		r.Use(s.rlsTxMiddleware)
		r.Use(requestTimeoutMiddleware(requestTimeout))
		r.Use(s.refuseUnwritableProject)
		r.Route("/secrets", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeSecretsWrite), s.idempotencyMiddleware, rateLimit(secretWriteRateLimit, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateSecret))
			r.With(s.requirePermission(domain.ScopeSecretsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListSecrets))
			r.With(s.requirePermission(domain.ScopeSecretsRead)).Get("/{secretID}", TypedHandler(s, http.StatusOK, s.handleGetSecret))
			r.With(s.requirePermission(domain.ScopeSecretsWrite), rateLimit(secretWriteRateLimit, time.Minute)).Patch("/{secretID}", TypedHandler(s, http.StatusOK, s.handleUpdateSecret))
			r.With(s.requirePermission(domain.ScopeSecretsWrite)).Delete("/{secretID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteSecret))
		})

		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/usage/history", TypedHandler(s, http.StatusOK, s.handleGetUsageHistory))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/usage/projects", TypedHandler(s, http.StatusOK, s.handleGetProjectCosts))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/usage/anomalies", TypedHandler(s, http.StatusOK, s.handleGetAnomalyAlerts))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/usage/meters", TypedHandler(s, http.StatusOK, s.handleGetUsageMeters))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/usage/export", TypedHandler(s, http.StatusOK, s.handleExportUsage))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/project-budget", TypedHandler(s, http.StatusOK, s.handleGetProjectBudget))
		r.With(s.requirePermission(domain.ScopeProjectsManage)).Put("/project-budget", TypedHandler(s, http.StatusOK, s.handleUpdateProjectBudget))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/cost-budgets", TypedHandler(s, http.StatusOK, s.handleListCostBudgets))
		r.With(s.requirePermission(domain.ScopeProjectsManage)).Put("/cost-budgets", TypedHandler(s, http.StatusOK, s.handlePutCostBudget))
		r.With(s.requirePermission(domain.ScopeProjectsManage)).Delete("/cost-budgets/{budgetID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteCostBudget))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/cost-holds", TypedHandler(s, http.StatusOK, s.handleListCostHolds))
		r.With(s.requireHoldApproval).Post("/cost-holds/{runID}/approve", TypedHandler(s, http.StatusOK, s.handleApproveCostHold))
		r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/anomaly-config", TypedHandler(s, http.StatusOK, s.handleGetAnomalyConfig))
		r.With(s.requirePermission(domain.ScopeProjectsManage)).Put("/anomaly-config", TypedHandler(s, http.StatusOK, s.handleUpdateAnomalyConfig))
		r.Route("/projects", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeProjectsManage), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateProject))
			r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListProjects))

			r.Route("/{projectID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeProjectsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetProject))
				r.With(s.requirePermission(domain.ScopeProjectsManage)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeleteProject))
				r.With(s.requireInternalSecretMiddleware).Put("/suspension", TypedHandler(s, http.StatusOK, s.handleSuspendProject))
				r.With(s.requireInternalSecretMiddleware).Delete("/suspension", TypedHandler(s, http.StatusOK, s.handleResumeProject))

				r.Route("/settings", func(r chi.Router) {
					r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetProjectSettings))
					r.With(s.requirePermission(domain.ScopeProjectsManage)).Put("/", TypedHandler(s, http.StatusOK, s.handleUpdateProjectSettings))
				})
			})
		})

		r.Route("/jobs", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware, rateLimit(jobCreateRateLimit, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateJob))
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListJobs))
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware, rateLimit(10, time.Minute)).Post("/batch", TypedHandler(s, http.StatusCreated, s.handleBatchCreateJobs))
			r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/batch-enable", TypedHandler(s, http.StatusOK, s.handleBatchEnableJobs))
			r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/batch-disable", TypedHandler(s, http.StatusOK, s.handleBatchDisableJobs))

			r.Route("/{jobID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetJob))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Patch("/", TypedHandler(s, http.StatusOK, s.handleUpdateJob))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeleteJob))
				r.With(s.requirePermission(domain.ScopeJobsTrigger), s.idempotencyMiddleware, unlessCounted(triggerLimit)).Post("/trigger", TypedHandler(s, http.StatusCreated, s.handleTriggerJob))
				r.With(s.requirePermission(domain.ScopeJobsTrigger), unlessCounted(bulkTriggerLimit)).Post("/trigger/bulk", TypedHandler(s, http.StatusCreated, s.handleBulkTriggerJob))
				r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/dependencies", TypedHandler(s, http.StatusCreated, s.handleCreateJobDependency))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/dependencies", TypedHandler(s, http.StatusOK, s.handleListJobDependencies))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/dependencies/{depID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteJobDependency))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/versions", TypedHandler(s, http.StatusOK, s.handleListJobVersions))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/versions/{versionID}", TypedHandler(s, http.StatusOK, s.handleGetJobVersion))
				r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/clone", TypedHandler(s, http.StatusCreated, s.handleCloneJob))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/health", TypedHandler(s, http.StatusOK, s.handleGetJobHealth))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/pause", TypedHandler(s, http.StatusOK, s.handlePauseJob))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/resume", TypedHandler(s, http.StatusOK, s.handleResumeJob))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/endpoint", TypedHandler(s, http.StatusOK, s.handleSetJobEndpoint))
				r.With(s.requirePermission(domain.ScopeJobsWrite), rateLimit(10, time.Minute)).Post("/endpoint/verify", TypedHandler(s, http.StatusOK, s.handleVerifyJobEndpoint))
				r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/canary", TypedHandler(s, http.StatusCreated, s.handleCreateJobCanary))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/canary", TypedHandler(s, http.StatusOK, s.handleGetJobCanary))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Patch("/canary", TypedHandler(s, http.StatusOK, s.handleUpdateJobCanary))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/canary/rollback", TypedHandler(s, http.StatusOK, s.handleRollbackJobCanary))
			})
		})

		r.Route("/bundles", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsRead), rateLimit(bundleRateLimit, time.Minute)).Post("/check", TypedHandler(s, http.StatusOK, s.handleCheckBundle))
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware, rateLimit(bundleRateLimit, time.Minute)).Post("/apply", TypedHandler(s, http.StatusOK, s.handleApplyBundle))
		})

		r.Route("/job-groups", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateJobGroup))
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListJobGroups))
			r.Route("/{groupID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetJobGroup))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Patch("/", TypedHandler(s, http.StatusOK, s.handleUpdateJobGroup))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeleteJobGroup))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/jobs", TypedHandler(s, http.StatusOK, s.handleListJobsByGroup))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/pause-all", TypedHandler(s, http.StatusOK, s.handlePauseAllJobsByGroup))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/resume-all", TypedHandler(s, http.StatusOK, s.handleResumeAllJobsByGroup))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/stats", TypedHandler(s, http.StatusOK, s.handleGetJobGroupStats))
			})
		})

		r.Route("/environments", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateEnvironment))
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListEnvironments))
			r.Route("/{envID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetEnvironment))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Patch("/", TypedHandler(s, http.StatusOK, s.handleUpdateEnvironment))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeleteEnvironment))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/archive", TypedHandler(s, http.StatusOK, s.handleArchiveEnvironment))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/unarchive", TypedHandler(s, http.StatusOK, s.handleUnarchiveEnvironment))
				r.With(s.requirePermission(domain.ScopeSecretsRead)).Get("/variables", TypedHandler(s, http.StatusOK, s.handleGetResolvedVariables))
			})
		})

		s.mountWorkflowReplayRoutes(r)
		s.mountWorkflowRunControlRoutes(r)
		r.Route("/runs", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListRuns))
			r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/dlq", TypedHandler(s, http.StatusOK, s.handleListDeadLetterRuns))
			r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/bulk-dlq-replay", TypedHandler(s, http.StatusOK, s.handleBulkReplayDeadLetterRuns))
			r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/bulk-cancel", TypedHandler(s, http.StatusOK, s.handleBulkCancelRuns))
			r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/bulk-cancel-all", TypedHandler(s, http.StatusOK, s.handleBulkCancelAll))
			r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/bulk-replay", TypedHandler(s, http.StatusOK, s.handleBulkReplayRuns))
			r.Route("/{runID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetRun))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Delete("/", TypedHandler(s, http.StatusOK, s.handleCancelRun))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/replay", TypedHandler(s, http.StatusCreated, s.handleReplayRun))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/dlq-replay", TypedHandler(s, http.StatusOK, s.handleReplayDeadLetterRun))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/children", TypedHandler(s, http.StatusOK, s.handleListChildRuns))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/events", TypedHandler(s, http.StatusOK, s.handleListRunEvents))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/checkpoints", TypedHandler(s, http.StatusOK, s.handleListRunCheckpoints))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/outputs", TypedHandler(s, http.StatusOK, s.handleListRunOutputs))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/debug", TypedHandler(s, http.StatusOK, s.handleSetDebugMode))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/lineage", TypedHandler(s, http.StatusOK, s.handleListRunLineage))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/dependency-status", TypedHandler(s, http.StatusOK, s.handleGetRunDependencyStatus))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Delete("/idempotency-key", TypedHandler(s, http.StatusOK, s.handleResetIdempotencyKey))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/reschedule", TypedHandler(s, http.StatusOK, s.handleRescheduleRun))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/pause", TypedHandler(s, http.StatusOK, s.handlePauseRun))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/resume", TypedHandler(s, http.StatusOK, s.handleResumeRun))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/restart", TypedHandler(s, http.StatusOK, s.handleRestartRun))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/state", TypedHandler(s, http.StatusOK, s.handleListRunState))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/resources", TypedHandler(s, http.StatusOK, s.handleListRunResources))
			})
		})

		r.Route("/batch-operations", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListBatchOperations))
			r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/{batchID}", TypedHandler(s, http.StatusOK, s.handleGetBatchOperation))
		})

		r.Route("/workers", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListWorkers))
			r.Route("/{workerID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetWorker))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/", TypedHandler(s, http.StatusOK, s.handleDeleteWorker))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/tasks", TypedHandler(s, http.StatusOK, s.handleListWorkerTasks))
			})
		})

		r.With(s.requireProjectContext, s.requirePermission(domain.ScopeRunsRead)).Get("/webhook-deliveries", TypedHandler(s, http.StatusOK, s.handleListWebhookDeliveries))
		r.With(s.requireProjectContext, s.requirePermission(domain.ScopeRunsWrite)).Post("/webhook-deliveries/{deliveryID}/retry", TypedHandler(s, http.StatusOK, s.handleRetryWebhookDelivery))

		r.Route("/webhooks", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.With(s.requirePermission(domain.ScopeWebhooksWrite), s.idempotencyMiddleware, rateLimit(webhookTestRateLimit, time.Minute)).Post("/test", TypedHandler(s, http.StatusOK, s.handleTestWebhook))
			r.Route("/deliveries", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListWebhookDeliveries))
				r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/{id}", TypedHandler(s, http.StatusOK, s.handleGetWebhookDelivery))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/{id}/retry", TypedHandler(s, http.StatusOK, s.handleRetryWebhookDelivery))
				r.With(s.requirePermission(domain.ScopeRunsWrite)).Post("/{id}/replay", TypedHandler(s, http.StatusCreated, s.handleReplayWebhookDelivery))
			})
			r.Route("/url-review", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeWebhooksRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetWebhookURLReview))
				r.With(s.requirePermission(domain.ScopeProjectsManage)).Put("/", TypedHandler(s, http.StatusOK, s.handleSetWebhookURLReview))
				r.With(s.requirePermission(domain.ScopeProjectsManage)).Post("/approvals", TypedHandler(s, http.StatusOK, s.handleApproveWebhookURL))
			})
			r.Route("/subscriptions", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeWebhooksWrite)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateWebhookSubscription))
				r.With(s.requirePermission(domain.ScopeWebhooksRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListWebhookSubscriptions))
				r.With(s.requirePermission(domain.ScopeWebhooksWrite)).Delete("/{id}", TypedHandler(s, http.StatusNoContent, s.handleDeleteWebhookSubscription))
				r.With(s.requirePermission(domain.ScopeWebhooksWrite)).Post("/{id}/rotate-secret", TypedHandler(s, http.StatusOK, s.handleRotateWebhookSecret))
				r.With(s.requirePermission(domain.ScopeWebhooksWrite), s.idempotencyMiddleware, rateLimit(webhookTestRateLimit, time.Minute)).Post("/{id}/test", TypedHandler(s, http.StatusOK, s.handleTestWebhookSubscription))
			})
		})

		r.Route("/notification-channels", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateNotificationChannel))
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListNotificationChannels))
			r.Route("/{channelID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetNotificationChannel))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Patch("/", TypedHandler(s, http.StatusOK, s.handleUpdateNotificationChannel))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeleteNotificationChannel))
			})
		})
		r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/notification-deliveries", TypedHandler(s, http.StatusOK, s.handleListNotificationDeliveries))

		r.Route("/log-drains", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListLogDrains))
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateLogDrain))
			r.Route("/{drainID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetLogDrain))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Patch("/", TypedHandler(s, http.StatusOK, s.handleUpdateLogDrain))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeleteLogDrain))
			})
		})

		r.Route("/api-keys", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeAPIKeysManage), rateLimit(10, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateAPIKey))
			r.With(s.requireAPIKeyList).Get("/", TypedHandler(s, http.StatusOK, s.handleListAPIKeys))
			r.With(s.requirePermission(domain.ScopeAPIKeysManage)).Get("/expiring-soon", TypedHandler(s, http.StatusOK, s.handleListExpiringKeys))
			r.With(s.requirePermission(domain.ScopeAPIKeysManage), rateLimit(10, time.Minute)).Post("/{keyID}/rotate", TypedHandler(s, http.StatusCreated, s.handleRotateAPIKey))
			r.With(s.requirePermission(domain.ScopeAPIKeysManage), rateLimit(10, time.Minute)).Delete("/{keyID}", TypedHandler(s, http.StatusOK, s.handleRevokeAPIKey))
		})

		// No idempotency on the create: it would store the answer, which holds the key.
		r.Route("/support-grants", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.Use(s.requirePermission(domain.ScopeAll))
			r.With(rateLimit(10, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateSupportGrant))
			r.Get("/", TypedHandler(s, http.StatusOK, s.handleListSupportGrants))
			r.Delete("/{grantID}", TypedHandler(s, http.StatusNoContent, s.handleRevokeSupportGrant))
		})

		r.With(s.requirePermission(domain.ScopeAPIKeysManage)).Post("/cli/device-codes/approve", TypedHandler(s, http.StatusOK, s.handleApproveDeviceCode))

		r.With(s.requirePermission(domain.ScopeStatsRead)).Get("/stats", TypedHandler(s, http.StatusOK, s.handleStats))
		r.With(s.requirePermission(domain.ScopeRunsRead)).Post("/sse-token", TypedHandler(s, http.StatusCreated, s.handleCreateSSEToken))

		r.Route("/analytics", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.Use(s.requireProjectWideAnalytics)
			r.Use(s.readFromAnalyticsPool)
			// ClickHouse answers all of them, or the answer says why not.
			r.With(s.requirePermission(domain.ScopeStatsRead)).Get("/performance", TypedHandler(s, http.StatusOK, s.handleGetPerformanceAnalytics))
			r.With(s.requirePermission(domain.ScopeStatsRead)).Get("/costs", TypedHandler(s, http.StatusOK, s.handleGetCostAnalytics))
			r.With(s.requirePermission(domain.ScopeStatsRead)).Get("/costs/trends", TypedHandler(s, http.StatusOK, s.handleGetCostTrends))
			r.With(s.requirePermission(domain.ScopeStatsRead)).Get("/costs/top", TypedHandler(s, http.StatusOK, s.handleGetTopCosts))
			r.With(s.requirePermission(domain.ScopeStatsRead)).Get("/approvals", TypedHandler(s, http.StatusOK, s.handleGetApprovalStats))
			r.With(s.requirePermission(domain.ScopeStatsRead)).Get("/cost-insights", TypedHandler(s, http.StatusOK, s.handleGetCostInsights))

			// Run, cost, and event analytics
			r.Group(func(r chi.Router) {
				r.Use(s.requirePermission(domain.ScopeStatsRead))

				r.Route("/runs", func(r chi.Router) {
					r.Get("/timeline", TypedHandler(s, http.StatusOK, s.handleRunTimeline))
					r.Get("/duration-distribution", TypedHandler(s, http.StatusOK, s.handleRunDurationDistribution))
					r.Get("/failure-reasons", TypedHandler(s, http.StatusOK, s.handleRunFailureReasons))
					r.Get("/summary", TypedHandler(s, http.StatusOK, s.handleRunSummary))
					r.Get("/by-trigger", TypedHandler(s, http.StatusOK, s.handleRunsByTrigger))
				})

				r.Route("/jobs", func(r chi.Router) {
					r.Get("/comparison", TypedHandler(s, http.StatusOK, s.handleJobComparison))
					r.Get("/reliability", TypedHandler(s, http.StatusOK, s.handleJobReliability))
					r.Get("/by-version", TypedHandler(s, http.StatusOK, s.handleRunsByVersion))
					r.Get("/cost-ranking", TypedHandler(s, http.StatusOK, s.handleJobCostRanking))
					r.Get("/top-failing", TypedHandler(s, http.StatusOK, s.handleTopFailingJobs))
					r.Get("/{jobID}/history", TypedHandler(s, http.StatusOK, s.handleJobHistory))
				})

				r.Route("/tags", func(r chi.Router) {
					r.Get("/summary", TypedHandler(s, http.StatusOK, s.handleTagSummary))
					r.Get("/top-failing", TypedHandler(s, http.StatusOK, s.handleTopFailingTags))
					r.Get("/cost", TypedHandler(s, http.StatusOK, s.handleTagCost))
				})

				r.Route("/pipelines", func(r chi.Router) {
					r.Get("/completion-rates", TypedHandler(s, http.StatusOK, s.handlePipelineCompletionRates))
					r.Get("/summary", TypedHandler(s, http.StatusOK, s.handlePipelineAnalyticsSummary))
					r.Get("/{pipelineID}/step-durations", TypedHandler(s, http.StatusOK, s.handlePipelineStepDurations))
				})

				r.Route("/webhooks", func(r chi.Router) {
					r.Get("/delivery-stats", TypedHandler(s, http.StatusOK, s.handleWebhookDeliveryStats))
					r.Get("/endpoint-health", TypedHandler(s, http.StatusOK, s.handleWebhookEndpointHealth))
					r.Get("/top-failing", TypedHandler(s, http.StatusOK, s.handleTopFailingWebhooks))
				})

				r.Route("/events", func(r chi.Router) {
					r.Get("/volume", TypedHandler(s, http.StatusOK, s.handleEventVolume))
					r.Get("/latency", TypedHandler(s, http.StatusOK, s.handleEventLatency))
				})

				r.Get("/costs/forecast", TypedHandler(s, http.StatusOK, s.handleCostForecast))
				r.Get("/costs/by-trigger", TypedHandler(s, http.StatusOK, s.handleCostByTrigger))
			})
		})

		r.Route("/roles", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.With(s.requirePermission(domain.ScopeRBACManage), s.idempotencyMiddleware, rateLimit(rbacWriteRateLimit, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateRole))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/", TypedHandler(s, http.StatusOK, s.handleListRoles))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/{roleID}", TypedHandler(s, http.StatusOK, s.handleGetRole))
			r.With(s.requirePermission(domain.ScopeRBACManage), rateLimit(rbacWriteRateLimit, time.Minute)).Patch("/{roleID}", TypedHandler(s, http.StatusOK, s.handleUpdateRole))
			r.With(s.requirePermission(domain.ScopeRBACManage), rateLimit(rbacWriteRateLimit, time.Minute)).Delete("/{roleID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteRole))
		})

		// The sign-in service ends sessions here; their tokens stop at once.
		r.With(s.requireInternalSecretMiddleware).Post("/sessions/revocations", TypedHandler(s, http.StatusNoContent, s.handleRevokeSessions))

		r.Route("/oidc-mappings", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeRBACManage), s.idempotencyMiddleware, rateLimit(rbacWriteRateLimit, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateOIDCMapping))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/", TypedHandler(s, http.StatusOK, s.handleListOIDCMappings))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Delete("/{mappingID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteOIDCMapping))
		})

		r.Route("/members", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.With(s.requirePermission(domain.ScopeRBACManage), s.idempotencyMiddleware, rateLimit(memberChangeRateLimit, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleAssignMember))
			r.With(s.requirePermission(domain.ScopeRBACManage), s.idempotencyMiddleware, rateLimit(rbacWriteRateLimit, time.Minute)).Post("/bulk", TypedHandler(s, http.StatusOK, s.handleBulkAssignMembers))
			// No permission gate: an organization owner holds none in a project
			// until this call, which checks ownership itself.
			r.With(s.idempotencyMiddleware, rateLimit(10, time.Minute)).Post("/self-grant", TypedHandler(s, http.StatusCreated, s.handleSelfGrantRole))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/", TypedHandler(s, http.StatusOK, s.handleListMembers))
			r.With(s.requirePermission(domain.ScopeRBACManage), rateLimit(memberChangeRateLimit, time.Minute)).Delete("/{userID}", TypedHandler(s, http.StatusNoContent, s.handleRemoveMember))
		})

		r.With(s.requirePermission(domain.ScopeRBACManage), rateLimit(seedRolesRateLimit, time.Minute)).Post("/seed-roles", TypedHandler(s, http.StatusOK, s.handleSeedSystemRoles))
		r.Route("/audit-events", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/", TypedHandler(s, http.StatusOK, s.handleListAuditEvents))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/export", TypedHandler(s, http.StatusOK, s.handleExportAuditEvents))
			r.With(s.requirePermission(domain.ScopeRBACManage), s.auditVerifyRateLimit).Get("/verify", TypedHandler(s, http.StatusOK, s.handleVerifyAuditChain))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/{id}", TypedHandler(s, http.StatusOK, s.handleGetAuditEvent))
		})

		// Audit admin surface. Mounted under /v1 so they pick up the shared
		// auth + rate-limit + timeout middleware stack. requireInternalSecretMiddleware
		// gates the entire route group at the router layer (defense-in-depth);
		// handlers also call requireAdmin internally for belt-and-suspenders.
		r.Route("/audit", func(r chi.Router) {
			r.Use(s.requireInternalSecretMiddleware)
			r.Get("/deadletter", TypedHandler(s, http.StatusOK, s.handleListDeadletter))
			r.Post("/deadletter/{id}/replay", TypedHandler(s, http.StatusOK, s.handleReplayDeadletter))
			r.Delete("/deadletter/{id}", TypedHandler(s, http.StatusOK, s.handleDropDeadletter))
		})
		r.Route("/deliveries/pause", func(r chi.Router) {
			r.Use(s.requireInternalSecretMiddleware)
			r.Get("/", TypedHandler(s, http.StatusOK, s.handleGetDeliveryPause))
			r.Put("/", TypedHandler(s, http.StatusOK, s.handlePauseDeliveries))
			r.Delete("/", TypedHandler(s, http.StatusOK, s.handleResumeDeliveries))
		})
		r.Route("/projects/{id}/audit", func(r chi.Router) {
			r.Use(s.requireInternalSecretMiddleware)
			r.Get("/retention", TypedHandler(s, http.StatusOK, s.handleGetAuditRetention))
			r.Put("/retention", TypedHandler(s, http.StatusOK, s.handleSetAuditRetention))
			r.Post("/rotate-key", TypedHandler(s, http.StatusOK, s.handleRotateAuditSigningKey))
		})
		r.With(s.requireInternalSecretMiddleware).Put("/projects/{id}/quotas/audit-export-cap", TypedHandler(s, http.StatusOK, s.handleUpdateAuditExportCap))

		r.Route("/export", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/jobs", TypedHandler(s, http.StatusOK, s.handleExportJobs))
			r.With(s.requirePermission(domain.ScopeRunsRead)).Get("/runs", TypedHandler(s, http.StatusOK, s.handleExportRuns))
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/pipelines", TypedHandler(s, http.StatusOK, s.handleExportPipelines))
		})

		r.Route("/resource-policies", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.With(s.requirePermission(domain.ScopeRBACManage), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateResourcePolicy))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/", TypedHandler(s, http.StatusOK, s.handleListResourcePolicies))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Delete("/{policyID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteResourcePolicy))
		})

		r.Route("/tag-policies", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.With(s.requirePermission(domain.ScopeRBACManage), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateTagPolicy))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Get("/", TypedHandler(s, http.StatusOK, s.handleListTagPolicies))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Delete("/{policyID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteTagPolicy))
		})

		r.Route("/pipeline-policies", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/{projectID}", TypedHandler(s, http.StatusOK, s.handleGetPipelinePolicy))
			r.With(s.requirePermission(domain.ScopeRBACManage)).Put("/{projectID}", TypedHandler(s, http.StatusOK, s.handleUpsertPipelinePolicy))
		})

		r.Route("/pipelines", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopePipelinesWrite), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreatePipeline))
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListPipelines))
			r.Route("/{pipelineID}", func(r chi.Router) {
				r.Use(s.requirePipelineReach)
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetPipeline))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Patch("/", TypedHandler(s, http.StatusOK, s.handleUpdatePipeline))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeletePipeline))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Post("/dry-run", TypedHandler(s, http.StatusOK, s.handleDryRunPipeline))
				r.With(s.requireProjectContext, s.requirePermission(domain.ScopePipelinesRead)).Post("/plan", TypedHandler(s, http.StatusOK, s.handlePipelinePlan))
				r.With(s.requirePermission(domain.ScopePipelinesRead), rateLimit(simulateRateLimit, time.Minute)).Post("/simulate", TypedHandler(s, http.StatusOK, s.handleSimulatePipeline))
				r.With(s.requirePermission(domain.ScopePipelinesWrite), s.idempotencyMiddleware, rateLimit(simulateRateLimit, time.Minute)).Post("/simulations", TypedHandler(s, http.StatusCreated, s.handleSavePipelineSimulation))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/simulations/{simulationID}", TypedHandler(s, http.StatusOK, s.handleGetPipelineSimulation))
				r.With(s.requirePermission(domain.ScopePipelinesWrite), rateLimit(simulateRateLimit, time.Minute)).Post("/simulations/{simulationID}/share", TypedHandler(s, http.StatusCreated, s.handleSharePipelineSimulation))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Delete("/simulations/{simulationID}/share", TypedHandler(s, http.StatusNoContent, s.handleRevokePipelineSimulationShare))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/graph", TypedHandler(s, http.StatusOK, s.handlePipelineGraph))
				r.With(s.requirePermission(domain.ScopePipelinesTrigger), s.idempotencyMiddleware).Post("/trigger", TypedHandler(s, http.StatusCreated, s.handleTriggerPipeline))
				r.With(s.requirePermission(domain.ScopePipelinesWrite), s.idempotencyMiddleware).Post("/clone", TypedHandler(s, http.StatusCreated, s.handleClonePipeline))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/runs", TypedHandler(s, http.StatusOK, s.handleListPipelineRuns))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/versions", TypedHandler(s, http.StatusOK, s.handleListPipelineVersions))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/draft", TypedHandler(s, http.StatusOK, s.handleGetPipelineDraft))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Put("/draft", TypedHandler(s, http.StatusOK, s.handleSavePipelineDraft))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Delete("/draft", TypedHandler(s, http.StatusNoContent, s.handleDeletePipelineDraft))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Post("/draft/validate", TypedHandler(s, http.StatusOK, s.handleValidatePipelineDraft))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/draft/publish", TypedHandler(s, http.StatusOK, s.handlePublishPipelineDraft))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/versions/{versionID}", TypedHandler(s, http.StatusOK, s.handleGetPipelineVersion))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/versions/{versionID}/steps", TypedHandler(s, http.StatusOK, s.handleListPipelineVersionSteps))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/versions/{fromVersionID}/diff/{toVersionID}", TypedHandler(s, http.StatusOK, s.handlePipelineVersionDiff))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/versions/{versionID}/impact", TypedHandler(s, http.StatusOK, s.handlePipelineVersionImpact))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/active-versions", TypedHandler(s, http.StatusOK, s.handleGetActiveVersions))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Patch("/canary", TypedHandler(s, http.StatusOK, s.handleUpdateCanaryDeployment))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/canary", TypedHandler(s, http.StatusOK, s.handleGetCanaryStatus))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/canary/rollback", TypedHandler(s, http.StatusOK, s.handleRollbackCanaryDeployment))
			})
		})

		r.With(s.requireProjectContext, s.requirePermission(domain.ScopePipelinesRead), rateLimit(simulateRateLimit, time.Minute)).Post("/pipeline-simulations/shared", TypedHandler(s, http.StatusOK, s.handleGetSharedPipelineSimulation))
		r.With(s.requireProjectContext, s.requirePermission(domain.ScopePipelinesRead), rateLimit(suiteRateLimit, time.Minute)).Post("/pipeline-test-suites/run", TypedHandler(s, http.StatusOK, s.handleRunPipelineTestSuite))

		r.With(s.requirePermission(domain.ScopePipelinesWrite), s.idempotencyMiddleware).Post("/canary-deployments", TypedHandler(s, http.StatusCreated, s.handleCreateCanaryDeployment))

		r.Route("/deployments", func(r chi.Router) {
			r.Use(s.requireProjectContext)
			r.With(s.requirePermission(domain.ScopePipelinesWrite), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateDeploymentVersion))
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListDeploymentVersions))
			r.Route("/{deploymentID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/finalize", TypedHandler(s, http.StatusOK, s.handleFinalizeDeploymentVersion))
				// A bundle is applied here, so the limit is the one of the apply.
				r.With(s.requirePermission(domain.ScopePipelinesWrite), rateLimit(bundleRateLimit, time.Minute)).Post("/promote", TypedHandler(s, http.StatusOK, s.handlePromoteDeploymentVersion))
				r.With(s.requirePermission(domain.ScopePipelinesWrite), rateLimit(bundleRateLimit, time.Minute)).Post("/rollback", TypedHandler(s, http.StatusOK, s.handleRollbackDeploymentVersion))
			})
		})

		r.Route("/event-sources", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListEventSources))
			r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateEventSource))
			r.Route("/{sourceID}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetEventSource))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Patch("/", TypedHandler(s, http.StatusNoContent, s.handleUpdateEventSource))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/", TypedHandler(s, http.StatusNoContent, s.handleDeleteEventSource))
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/subscriptions", TypedHandler(s, http.StatusOK, s.handleListEventSourceSubscriptions))
				r.With(s.requirePermission(domain.ScopeJobsWrite), s.idempotencyMiddleware).Post("/subscribe", TypedHandler(s, http.StatusCreated, s.handleSubscribeToEventSource))
				r.With(s.requirePermission(domain.ScopeJobsWrite)).Delete("/subscriptions/{subID}", TypedHandler(s, http.StatusNoContent, s.handleDeleteEventSubscription))
			})
		})
		r.With(
			s.requireAnyPermission(domain.ScopeJobsTrigger, domain.ScopePipelinesTrigger),
			rateLimit(triggerRateLimitRequests, triggerRateLimitWindow),
		).Post("/events/dispatch", TypedHandler(s, http.StatusOK, s.handleDispatchEvent))

		r.Route("/events", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListEventTriggers))
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/stats", TypedHandler(s, http.StatusOK, s.handleGetEventTriggerStats))
			r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/storage", TypedHandler(s, http.StatusOK, s.handleGetEventStorage))
			r.With(s.requirePermission(domain.ScopeJobsWrite)).Post("/purge", TypedHandler(s, http.StatusOK, s.handlePurgeEventTriggers))
			r.Route("/prefix/{prefix}", func(r chi.Router) {
				r.With(s.requireAnyPermission(domain.ScopeJobsTrigger, domain.ScopePipelinesTrigger), s.idempotencyMiddleware, rateLimit(triggerRateLimitRequests, triggerRateLimitWindow)).Post("/send", TypedHandler(s, http.StatusOK, s.handleSendEventByPrefix))
			})
			r.Route("/{eventKey}", func(r chi.Router) {
				r.With(s.requirePermission(domain.ScopeJobsRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetEventTrigger))
				r.With(s.requireAnyPermission(domain.ScopeJobsWrite, domain.ScopePipelinesWrite)).Delete("/", TypedHandler(s, http.StatusOK, s.handleCancelEventTrigger))
				r.With(s.requireAnyPermission(domain.ScopeJobsTrigger, domain.ScopePipelinesTrigger), s.idempotencyMiddleware, rateLimit(triggerRateLimitRequests, triggerRateLimitWindow)).Post("/send", TypedHandler(s, http.StatusOK, s.handleSendEvent))
			})
		})

		r.Route("/pipeline-dead-letters", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListPipelineDeadLetters))
			r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/{deadLetterID}/replay", TypedHandler(s, http.StatusOK, s.handleReplayPipelineDeadLetter))
		})

		r.Route("/workflows", func(r chi.Router) {
			r.With(s.requireProjectContext, s.requirePermission(domain.ScopeWorkflowsWrite), rateLimit(workflowRegisterRateLimit, time.Minute)).Post("/register", TypedHandler(s, http.StatusOK, s.handleRegisterWorkflows))
			r.With(s.requireProjectContext, s.requirePermission(domain.ScopeWorkflowsTrigger), unlessCounted(triggerLimit)).Post("/{workflowID}/trigger", TypedHandler(s, http.StatusCreated, s.handleTriggerWorkflow))
			r.With(s.requireProjectContext, s.requirePermission(domain.ScopeWorkflowsRead)).Get("/{workflowID}", TypedHandler(s, http.StatusOK, s.handleGetWorkflow))
		})

		r.Route("/approvals", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListApprovals))
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/{approvalID}", TypedHandler(s, http.StatusOK, s.handleGetApproval))
			// A repeat returns the first answer without the idempotency middleware.
			r.With(s.requirePermission(domain.ScopePipelinesWrite), rateLimit(approvalDecideRateLimit, time.Minute)).Post("/{approvalID}/decide", TypedHandler(s, http.StatusOK, s.handleDecideApproval))
		})

		r.Route("/approval-routes", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListApprovalRoutes))
			r.With(s.requirePermission(domain.ScopeRBACManage), s.idempotencyMiddleware, rateLimit(rbacWriteRateLimit, time.Minute)).Post("/", TypedHandler(s, http.StatusCreated, s.handleCreateApprovalRoute))
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/{routeID}", TypedHandler(s, http.StatusOK, s.handleGetApprovalRoute))
			r.With(s.requirePermission(domain.ScopeRBACManage), rateLimit(rbacWriteRateLimit, time.Minute)).Put("/{routeID}", TypedHandler(s, http.StatusOK, s.handleReplaceApprovalRoute))
			r.With(s.requirePermission(domain.ScopeRBACManage), rateLimit(rbacWriteRateLimit, time.Minute)).Delete("/{routeID}", TypedHandler(s, http.StatusNoContent, s.handleArchiveApprovalRoute))
		})
		r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/approval-settings", TypedHandler(s, http.StatusOK, s.handleGetApprovalSettings))
		r.With(s.requirePermission(domain.ScopeRBACManage), rateLimit(rbacWriteRateLimit, time.Minute)).Put("/approval-settings", TypedHandler(s, http.StatusOK, s.handleReplaceApprovalSettings))

		r.Route("/pipeline-runs", func(r chi.Router) {
			r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleListPipelineRunsByProject))
			r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/bulk-cancel", TypedHandler(s, http.StatusOK, s.handleBulkCancelPipelineRuns))
			r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/bulk-replay", TypedHandler(s, http.StatusOK, s.handleBulkReplayPipelineRuns))
			r.Route("/{pipelineRunID}", func(r chi.Router) {
				r.Use(s.requirePipelineRunReach)
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/", TypedHandler(s, http.StatusOK, s.handleGetPipelineRun))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Delete("/", TypedHandler(s, http.StatusOK, s.handleCancelPipelineRun))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/pause", TypedHandler(s, http.StatusOK, s.handlePausePipelineRun))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/resume", TypedHandler(s, http.StatusOK, s.handleResumePipelineRun))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/labels", TypedHandler(s, http.StatusOK, s.handleGetPipelineRunLabels))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/steps", TypedHandler(s, http.StatusOK, s.handleListPipelineStepRuns))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/graph", TypedHandler(s, http.StatusOK, s.handleGetPipelineRunGraph))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/explain", TypedHandler(s, http.StatusOK, s.handleGetPipelineRunExplain))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/timeline", TypedHandler(s, http.StatusOK, s.handleGetPipelineRunTimeline))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/steps/{stepRef}/approve", TypedHandler(s, http.StatusOK, s.handleApprovePipelineStep))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/steps/{stepRef}/skip", TypedHandler(s, http.StatusOK, s.handleSkipPipelineStep))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/steps/{stepRef}/force-complete", TypedHandler(s, http.StatusOK, s.handleForceCompletePipelineStep))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/steps/{stepRef}/retry", TypedHandler(s, http.StatusCreated, s.handleRetryPipelineStep))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/steps/{stepRef}/replay-subtree", TypedHandler(s, http.StatusCreated, s.handleReplayPipelineSubtree))
				r.With(s.requirePermission(domain.ScopePipelinesTrigger)).Post("/retry", TypedHandler(s, http.StatusCreated, s.handleRetryPipelineRun))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/debug", TypedHandler(s, http.StatusOK, s.handleGetPipelineRunDebug))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/compare/{otherRunID}", TypedHandler(s, http.StatusOK, s.handleComparePipelineRuns))
				r.With(s.requirePermission(domain.ScopePipelinesWrite)).Post("/compensate", TypedHandler(s, http.StatusOK, s.handleCompensatePipelineRun))
				r.With(s.requirePermission(domain.ScopePipelinesRead)).Get("/compensation-plan", TypedHandler(s, http.StatusOK, s.handleGetCompensationPlan))
			})
		})

		// Admin DLQ recovery endpoints. RBAC is enforced in-handler via
		// the dlq:read / dlq:replay / dlq:purge scopes; each mutation
		// writes an audit entry with actor and before/after state.
		r.Route("/admin/dlq", func(r chi.Router) {
			r.Get("/", TypedHandler(s, http.StatusOK, s.handleAdminListDLQ))
			r.Post("/{run_id}/replay", TypedHandler(s, http.StatusOK, s.handleAdminReplayDLQ))
			r.Post("/{run_id}/unmask", TypedHandler(s, http.StatusOK, s.handleAdminUnmaskDLQ))
			r.Post("/{run_id}/purge", TypedHandler(s, http.StatusOK, s.handleAdminPurgeDLQ))
		})
	})

	r.Route("/sdk/v1", func(r chi.Router) {
		r.Use(requireSDKJSON)
		r.Use(requestTimeoutMiddleware(requestTimeout))
		s.mountWorkflowStepRoutes(r)
		r.Route("/runs/{runID}", func(r chi.Router) {
			r.Use(s.runTokenAuth) // must be inside {runID} group so chi.URLParam("runID") is populated
			r.Use(s.sdkResponseHeaders)
			r.Use(s.projectRateLimit)
			r.Get("/payload", TypedHandler(s, http.StatusOK, s.handleSDKGetPayload))
			r.Post("/values", s.handleSDKUploadValue)
			r.Get("/values/{valueID}", s.handleSDKReadValue)
			r.Post("/log", TypedHandler(s, http.StatusCreated, s.handleSDKLog))
			r.Post("/events", TypedHandler(s, http.StatusCreated, s.handleSDKEvents))
			r.Post("/progress", TypedHandler(s, http.StatusCreated, s.handleSDKProgress))
			r.Post("/annotate", TypedHandler(s, http.StatusOK, s.handleSDKAnnotate))
			r.Post("/heartbeat", TypedHandler(s, http.StatusOK, s.handleSDKHeartbeat))
			r.Post("/checkpoint", TypedHandler(s, http.StatusCreated, s.handleSDKCheckpoint))
			r.Post("/output", TypedHandler(s, http.StatusCreated, s.handleSDKOutput))
			r.Post("/complete", TypedHandler(s, http.StatusOK, s.handleSDKComplete))
			r.Post("/fail", TypedHandler(s, http.StatusOK, s.handleSDKFail))
			r.Post("/cost", TypedHandler(s, http.StatusOK, s.handleSDKCost))
			r.Post("/spawn", TypedHandler(s, http.StatusCreated, s.handleSDKSpawn))
			r.Post("/continue", TypedHandler(s, http.StatusCreated, s.handleSDKContinue))
			r.Post("/wait-for-event", TypedHandler(s, http.StatusOK, s.handleSDKWaitForEvent))
			r.Post("/state", TypedHandler(s, http.StatusCreated, s.handleSDKSetState))
			r.Get("/state", TypedHandler(s, http.StatusOK, s.handleSDKListState))
			r.Get("/state/{key}", TypedHandler(s, http.StatusOK, s.handleSDKGetState))
			r.Delete("/state/{key}", TypedHandler(s, http.StatusNoContent, s.handleSDKDeleteState))
			r.Post("/stream", TypedHandler(s, http.StatusOK, s.handleSDKStreamChunk))
			r.Post("/resources", TypedHandler(s, http.StatusCreated, s.handleSDKResources))
			r.Post("/resource-snapshot", TypedHandler(s, http.StatusCreated, s.handleSDKResourceSnapshot))
			r.Route("/memory", func(r chi.Router) {
				r.Post("/{key}", TypedHandler(s, http.StatusCreated, s.handleSDKSetMemory))
				r.Get("/{key}", TypedHandler(s, http.StatusOK, s.handleSDKGetMemory))
				r.Get("/", TypedHandler(s, http.StatusOK, s.handleSDKListMemory))
				r.Delete("/{key}", TypedHandler(s, http.StatusNoContent, s.handleSDKDeleteMemory))
			})
		})
	})

	// API Reference
	r.Get("/reference", s.handleAPIReference)
	r.Get("/reference/openapi.json", s.handleOpenAPISpec)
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

func gzipBytes(src []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	if _, err := zw.Write(src); err != nil {
		_ = zw.Close()
		return nil
	}
	if err := zw.Close(); err != nil {
		return nil
	}
	return buf.Bytes()
}
