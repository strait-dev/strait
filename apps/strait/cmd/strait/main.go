package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/lmittmann/tint"
	"github.com/redis/go-redis/v9"
	concpool "github.com/sourcegraph/conc/pool"
	"go.opentelemetry.io/otel"
	otelattr "go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"

	"strait/internal/api"
	grpcserver "strait/internal/api/grpc"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/eventfilter"
	"strait/internal/health"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/usage"
	"strait/internal/wake"
	"strait/internal/webhook"
	"strait/internal/workflow"
)

// The process modes and the command that runs them.
const (
	modeAPI      = "api"
	modeWorker   = "worker"
	modeAll      = "all"
	serveCommand = "serve"
)

var (
	version = "dev"
	commit  = "none"
	date    = "unknown"
)

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	code := run(ctx)
	cancel()
	os.Exit(code)
}

func run(ctx context.Context) int {
	if err := newRootCommand().ExecuteContext(ctx); err != nil { //nolint:contextcheck // cobra hands each command the context through ExecuteContext
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

//nolint:cyclop,gocognit,gocyclo,maintidx // startup order, and the reverse order of its defers is the shutdown order
func runServe(ctx context.Context, modeOverride string) error {
	// Load config
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	// CLI flag overrides env
	if modeOverride != "" {
		cfg.Mode = modeOverride
	}

	// Validate mode
	switch cfg.Mode {
	case modeAPI, modeWorker, modeAll:
		// Standard modes: fall through to normal service startup.
	default:
		return fmt.Errorf("invalid mode %q: must be api, worker, or all", cfg.Mode)
	}

	logDrainAllow, err := parseLogDrainAllowlist(cfg)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	setupLogging(cfg.LogLevel, cfg.LogFormat, "strait", cfg.SentryEnvironment)

	if cfg.SentryDSN != "" {
		release := cfg.SentryRelease
		if release == "" {
			release = telemetry.BuildSentryRelease(version, commit)
		}
		shutdownSentry, err := telemetry.InitSentry(telemetry.SentryConfig{
			DSN:                     cfg.SentryDSN,
			Environment:             cfg.SentryEnvironment,
			Release:                 release,
			TracesSampleRate:        cfg.SentryTracesSampleRate,
			Debug:                   cfg.SentryDebug,
			MaxBreadcrumbs:          cfg.SentryMaxBreadcrumbs,
			MaxSpans:                cfg.SentryMaxSpans,
			MaxErrorDepth:           cfg.SentryMaxErrorDepth,
			StrictTraceContinuation: cfg.SentryStrictTraceContinuation,
		})
		if err != nil {
			return err
		}
		defer shutdownSentry()

		// Re-wrap the slog handler to pipe Error-level logs to Sentry.
		currentHandler := slog.Default().Handler()
		sentryLogger := slog.New(telemetry.NewSentryHandler(currentHandler))
		slog.SetDefault(sentryLogger)

		slog.Info("sentry initialized",
			"environment", cfg.SentryEnvironment,
			"release", release,
			"traces_sample_rate", cfg.SentryTracesSampleRate,
		)
	} else {
		telemetry.DisableSentry()
	}

	slog.Info("starting strait",
		"version", version,
		"commit", commit,
		"mode", cfg.Mode,
		"port", cfg.Port,
	)

	// Initialize OpenTelemetry tracing
	shutdownTracer, err := telemetry.InitWithOptions(ctx, "strait", cfg.OTELEndpoint, cfg.SentryEnvironment, telemetry.TraceOptions{SampleRate: cfg.OTELTracesSampleRate})
	if err != nil {
		return fmt.Errorf("init telemetry: %w", err)
	}
	defer func() { //nolint:contextcheck // flushes after the serve context is already cancelled
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := shutdownTracer(shutdownCtx); err != nil {
			slog.Error("failed to shutdown tracer", "error", err)
		}
	}()

	metrics, metricsHandler, shutdownMetrics, err := telemetry.InitMetrics("strait", cfg.SentryEnvironment)
	if err != nil {
		return fmt.Errorf("init metrics: %w", err)
	}
	defer func() { //nolint:contextcheck // flushes after the serve context is already cancelled
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := shutdownMetrics(shutdownCtx); err != nil {
			slog.Error("failed to shutdown metrics", "error", err)
		}
	}()

	profilingShutdown, err := telemetry.InitProfiling(telemetry.ProfilingConfig{
		Endpoint:    cfg.PyroscopeEndpoint,
		AuthToken:   cfg.PyroscopeAuthToken,
		ServiceName: "strait",
		Environment: cfg.SentryEnvironment,
	})
	if err != nil {
		slog.Error("failed to init profiling", "error", err)
	} else {
		defer profilingShutdown()
	}
	logProfilingStartup(slog.Default(), cfg)
	if cfg.ProfilingEnabled {
		telemetry.EnableRuntimeProfiling(cfg.ProfilingMutexFraction, cfg.ProfilingBlockRate)
	}

	// Initialize OTel log bridge to export structured logs via OTLP.
	otelLogger, shutdownLogBridge, err := telemetry.InitLogBridge(ctx, "strait", cfg.OTELEndpoint, cfg.SentryEnvironment)
	if err != nil {
		return fmt.Errorf("init log bridge: %w", err)
	}
	defer func() { //nolint:contextcheck // flushes after the serve context is already cancelled
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer shutdownCancel()
		if err := shutdownLogBridge(shutdownCtx); err != nil {
			slog.Error("failed to shutdown log bridge", "error", err)
		}
	}()
	if otelLogger != nil {
		// Chain OTel log handler with the existing handler (which may already
		// include Sentry) so log records flow to both stdout and the OTel pipeline.
		currentHandler := slog.Default().Handler()
		tee := telemetry.NewTeeHandler(currentHandler, otelLogger.Handler())
		slog.SetDefault(slog.New(tee))
	}

	// Initialize ClickHouse (optional analytics backend).
	// ClickHouse is never required for operational correctness; degrade gracefully.
	chClient, err := clickhouse.New(clickhouse.Config{
		URL:          cfg.ClickHouseURL,
		Database:     cfg.ClickHouseDatabase,
		Enabled:      cfg.ClickHouseEnabled,
		MaxOpenConns: 10,
		MaxIdleConns: 5,
	}, slog.Default())
	if err != nil {
		slog.Warn("clickhouse unavailable, analytics disabled", "error", err)
	}
	if chClient != nil {
		if err := clickhouse.CreateSchema(ctx, chClient); err != nil {
			slog.Warn("clickhouse schema creation failed, analytics disabled", "error", err)
			_ = chClient.Close()
			chClient = nil
		}
	}
	if chClient != nil {
		slog.Info("clickhouse enabled", "database", cfg.ClickHouseDatabase)
	}

	// The DB pools must be deferred before the exporter so LIFO order ensures:
	// exporter.Stop() (flush + goroutine drain) runs before pools.Close().
	waker := wake.New(slog.Default())
	pools, err := connectDatabasePools(ctx, cfg, waker.Instrument)
	if err != nil {
		if chClient != nil {
			_ = chClient.Close()
		}
		return err
	}
	defer pools.Close()
	// A wake is what lets an idle executor claim at once, so it is sent on the
	// dispatch pool.
	stopWaker := startWaker(ctx, waker, pools.dispatch)
	defer stopWaker()
	if chClient != nil {
		defer chClient.Close()
	}

	chExporter := clickhouse.NewExporter(chClient, clickhouse.ExporterConfig{
		BatchSize:     cfg.ClickHouseBatchSize,
		FlushInterval: cfg.ClickHouseFlushInterval,
		Enabled:       cfg.ClickHouseExportEnabled,
	}, slog.Default())
	if chExporter != nil {
		if metrics != nil {
			chExporter.WithMetrics(&clickhouse.ExporterMetrics{
				DroppedRecords: metrics.ClickHouseDroppedRecords,
				FlushFailures:  metrics.ClickHouseFlushFailures,
			})
		}
		startExporter(ctx, chExporter)
		defer chExporter.Stop()
		slog.Info("clickhouse exporter enabled",
			"batch_size", cfg.ClickHouseBatchSize,
			"flush_interval", cfg.ClickHouseFlushInterval,
		)
	}

	poolTuners, err := newPoolTuners(pools)
	if err != nil {
		return err
	}

	// Run migrations
	if err := runMigrations(cfg.DatabaseURL, cfg.MigrationMode, cfg.MigrationLockTimeout); err != nil { //nolint:contextcheck // migrations are bounded by their own lock timeout
		return fmt.Errorf("run migrations: %w", err)
	}

	if err := pools.checkScopes(ctx); err != nil {
		return err
	}
	// Startup reads and the health probes span projects.
	startupCtx := store.PlatformContext(ctx, store.PlatformMonitoring)

	cacheWarmer, err := store.NewCacheWarmer(pools.serviceDB, slog.Default())
	if err != nil {
		return fmt.Errorf("init cache warmer: %w", err)
	}
	if err := cacheWarmer.Warm(startupCtx); err != nil {
		return fmt.Errorf("warm query cache: %w", err)
	}

	// Create dependencies.
	//
	// Each path gets a store and a queue on its own pool. The stores route
	// through the request transaction or read scope on the context (see
	// store.NewWithContextRouting), which is how row level security applies to
	// API requests; work with neither goes straight to the pool.
	sealer, err := newSealer(ctx, cfg)
	if err != nil {
		return err
	}
	bp := queue.NewBackpressure(pools.serviceDB, queue.BackpressureConfig{
		DefaultMaxTokens:    cfg.BackpressureDefaultMaxTokens,
		DefaultRefillPerSec: cfg.BackpressureDefaultRefillPerSec,
		LocalLeaseSize:      cfg.BackpressureLocalLeaseSize,
	}, cfg.BackpressureEnabled)
	pub, rdb, err := connectRedis(ctx, cfg)
	if err != nil {
		return err
	}
	defer rdb.Close()
	// Runs first: the publisher's subscriptions must stop before their client.
	defer func() { _ = pub.Close() }()

	usageRT, err := newUsageRuntime(cfg, pools.serviceDB, rdb)
	if err != nil {
		return err
	}
	paths, err := newDataPaths(pools, queue.PgQueConfig{
		TickInterval:        cfg.QueuePgQueTickInterval,
		TickIdleInterval:    cfg.QueuePgQueTickIdleInterval,
		MaintenanceInterval: cfg.QueuePgQueMaintenanceInterval,
		RotationPeriod:      cfg.QueuePgQueRotationPeriod,
		Lease:               cfg.StaleThreshold,
		Partitions:          cfg.WorkerPartitions,
		RunAdmission:        queue.UsageRunAdmission(usageRT.svc),
		RunCounter:          queue.UsageRunCounter(usageRT.svc),
	}, bp, func(queries *store.Queries) error {
		if chClient != nil {
			queries.SetClickHouseDB(chClient.DB())
		}
		queries.SetSealer(sealer)
		return setQueryKeys(queries, cfg)
	})
	if err != nil {
		return err
	}

	g := concpool.New().WithContext(ctx).WithFailFast()
	for _, tuner := range poolTuners {
		g.Go(tuner.Run)
	}
	cacheRegistry, cacheBus := startCacheBus(g, pub)
	goPlatform(g, store.PlatformScheduler, func(ctx context.Context) error {
		paths.dispatch.queue.RunTicker(ctx)
		return nil
	})
	g.Go(bp.RunRefills)
	startUsageReconcile(g, usageRT)
	startUsageLeases(g, usageRT)

	webhookBreaker := webhook.NewRedisWebhookCircuitBreaker(rdb, true)
	if err := metrics.ObserveWebhookBreakers(otel.Meter("strait"), webhookBreaker); err != nil {
		slog.Warn("failed to register webhook breaker metrics", "error", err)
	}
	webhookOptions := []webhook.DeliveryWorkerOption{
		webhook.WithCircuitBreaker(webhookBreaker),
		webhook.WithMetrics(metrics),
		webhook.WithMaxPayloadBytes(cfg.WebhookMaxPayloadBytes),
		webhook.WithConcurrency(cfg.WebhookConcurrency),
		webhook.WithHostConcurrency(cfg.WebhookHostConcurrency),
		webhook.WithChExporter(chExporter),
		webhook.WithAllowPrivateEndpoints(cfg.AllowPrivateEndpoints),
		webhook.WithHTTPTransport(cfg.WebhookTimeout, cfg.WebhookIdleConnTimeout, cfg.WebhookMaxIdleConns, cfg.WebhookMaxIdleConnsPerHost),
		webhook.WithBatchByURL(cfg.WebhookBatchEnabled),
		webhook.WithMaxBatchSize(cfg.WebhookMaxBatchSize),
	}
	// Webhook signing secrets are stored encrypted at rest when an
	// encryption key is configured, so the delivery worker must decrypt
	// before computing the outbound HMAC. Without this the signature is
	// computed over the AES-GCM ciphertext and cannot be verified by
	// subscribers.
	if webhookEnc, encErr := crypto.NewKeyRotatorFromStrings(cfg.EncryptionKey, cfg.EncryptionKeyOld...); cfg.EncryptionKey != "" && encErr == nil {
		webhookOptions = append(webhookOptions, webhook.WithSecretDecryptor(webhookEnc))
	} else if cfg.EncryptionKey != "" && encErr != nil {
		slog.Warn("failed to create encryptor for webhook secrets; webhook signature decryption disabled", "error", encErr)
	}
	eventNotifier := webhook.NewEventNotifier(paths.background.queries, slog.Default(), webhookOptions...)

	// Workflow progression runs on the path of whoever drives it.
	definitions := workflow.NewDefinitionCache(workflow.WorkflowDefinitionCacheConfig{Redis: rdb, VersionTTL: cfg.VersionCacheTTL})
	newWorkflows := func(path dataPath) workflowRuntime {
		engine := workflow.NewWorkflowEngine(path.queries, path.queue, slog.Default()).
			WithMaxNestingDepth(cfg.MaxWorkflowNestingDepth).
			WithMetrics(metrics).
			WithDefinitionCache(definitions)
		callback := workflow.NewStepCallback(path.queries, engine, slog.Default()).
			WithMetrics(metrics).
			WithDefinitionCache(definitions).
			WithWaitFilter(eventfilter.Eval).
			WithHandoffGroups()
		return workflowRuntime{engine: engine, callback: callback}
	}
	apiWorkflows := newWorkflows(paths.api)
	dispatchWorkflows := newWorkflows(paths.dispatch)
	backgroundWorkflows := newWorkflows(paths.background)

	// All three paths end runs, so they share one job dependents cache and its listener.
	dependents := dispatchWorkflows.callback.WithJobDependentsCache()
	apiWorkflows.callback.ShareJobDependentsCache(dependents)
	backgroundWorkflows.callback.ShareJobDependentsCache(dependents)
	goPlatform(g, store.PlatformWorkflow, func(ctx context.Context) error {
		dependents.ListenForJobDependencies(ctx, listenURL(cfg))
		return nil
	})

	probePool, err := connectProbeDatabase(ctx, cfg)
	if err != nil {
		return err
	}
	defer probePool.Close()

	healthReg := health.NewRegistry()
	healthReg.Register(health.NewChecker("database", store.New(probePool).Ping))
	healthReg.Register(health.NewRedisChecker(redisPingerAdapter{rdb}))
	healthReg.Register(health.NewAuditProbe(monitoredAuditCounter{queries: paths.api.queries}))
	healthReg.Register(health.NewAuditDMLGuardProbe(paths.api.queries))
	logAuditDMLGuardStartup(startupCtx, paths.api.queries, metrics)

	var apiEncryptor api.Encryptor
	apiEncryptor, err = crypto.NewKeyRotatorFromStrings(cfg.EncryptionKey, cfg.EncryptionKeyOld...)
	if err != nil {
		return fmt.Errorf("ENCRYPTION_KEY or ENCRYPTION_KEY_OLD is not a usable key: %w", err)
	}

	// Startup safety checks prevent silent corruption when required queue
	// triggers or migrations are missing.
	if err := scheduler.EnsureQueueTriggersPresent(startupCtx, pools.api); err != nil {
		return fmt.Errorf("queue trigger check: %w", err)
	}
	if err := paths.api.queries.CheckMigrationState(startupCtx, nil); err != nil {
		return fmt.Errorf("migration state: %w", err)
	}

	startWebhookWorker(g, cfg, eventNotifier)
	startNotificationWorker(g, cfg, paths.background.queries, metrics)
	startBudgetRelease(g, cfg.Mode, usage.NewBudgets(usage.NewPGBudgetStore(paths.background.queries), slog.Default()).WithEstimator(paths.background.queries))
	startRunCostSweep(g, cfg.Mode, usage.NewRunCostRecorder(usage.NewCostPGStore(pools.background), nil, slog.Default()))
	startLogDrainWorker(g, cfg, logDrainAllow, paths.background.queries, metrics)
	logPostgresSettings(ctx, paths.background.queries)
	startDBWatchdog(g, cfg, pools.background)
	startQueueHealthSampler(g, pools.backgroundDB)
	startDBPoolSamplers(g, pools)
	var chAnalytics api.AnalyticsStore
	if chClient != nil {
		chAnalytics = clickhouse.NewAnalyticsStore(chClient, clickhouse.NewPgHealthAdapter(pools.analyticsDB))
	}
	workerPlane, err := startGRPCServer(g, cfg, paths.dispatch.queries, pub, rdb, paths.dispatch.queue, version, apiEncryptor, //nolint:contextcheck // each stream carries its own context to the interceptors
		grpcserver.WithConnectionLimit(usage.NewConnectionLimiter(usageRT.svc, rdb)))
	if err != nil {
		return fmt.Errorf("starting grpc server: %w", err)
	}
	startAPIServer(apiServerDeps{ //nolint:contextcheck // cache callbacks outlive the caller by design
		group:              g,
		config:             cfg,
		queries:            paths.api.queries,
		txPool:             paths.api.db,
		dbPool:             paths.api.pool,
		analyticsDB:        pools.analyticsDB,
		queue:              paths.api.queue,
		publisher:          pub,
		cacheRegistry:      cacheRegistry,
		cacheBus:           cacheBus,
		metricsHandler:     metricsHandler,
		metrics:            metrics,
		stepCallback:       apiWorkflows.callback,
		workflowEngine:     apiWorkflows.engine,
		healthRegistry:     healthReg,
		redisClient:        rdb,
		encryptor:          apiEncryptor,
		analyticsStore:     chAnalytics,
		clickHouseExporter: chExporter,
		usage:              usageRT,
		logDrainAllow:      logDrainAllow,
	})
	workerDeps := workerRuntimeDeps{
		group:       g,
		config:      cfg,
		queries:     paths.background.queries,
		txPool:      paths.background.db,
		db:          paths.background.db,
		analyticsDB: pools.analyticsDB,
		dispatch: dispatchRuntime{
			dataPath: paths.dispatch, engine: dispatchWorkflows.engine, stepCallback: dispatchWorkflows.callback,
		},
		queue:              paths.background.queue,
		backpressure:       bp,
		publisher:          pub,
		cacheRegistry:      cacheRegistry,
		cacheBus:           cacheBus,
		redisClient:        rdb,
		metrics:            metrics,
		stepCallback:       backgroundWorkflows.callback,
		workflowEngine:     backgroundWorkflows.engine,
		healthRegistry:     healthReg,
		clickHouseExporter: chExporter,
		workerPlane:        workerPlane,
		encryptor:          apiEncryptor,
		usage:              usageRT,
	}
	startWorkerPlaneExecutor(workerDeps)
	startWorker(workerDeps) //nolint:contextcheck // breaker callbacks have no caller context
	startProfilingServer(g, cfg, rdb, metrics, version)

	if err := g.Wait(); err != nil {
		return fmt.Errorf("services: %w", err)
	}

	slog.Info("strait stopped")
	return nil
}

// startExporter starts the analytics exporter on a context the shutdown signal does not end:
// runs that finish during the drain still enqueue records, and the deferred Stop sends them.
func startExporter(ctx context.Context, exporter interface{ Start(ctx context.Context) }) {
	exporter.Start(context.WithoutCancel(ctx))
}

// redisPingerAdapter wraps *redis.Client to satisfy health.RedisPinger.
type redisPingerAdapter struct {
	rdb *redis.Client
}

func (r redisPingerAdapter) Ping(ctx context.Context) error {
	return r.rdb.Ping(ctx).Err()
}

// setupLogging configures the default slog logger from a level string and format.
// When format is "text", a colorized tint handler is used (useful for local dev).
// Otherwise the JSON handler from telemetry.NewJSONLogHandler is used.
func setupLogging(level, format, service, stage string) {
	var logLevel slog.Level
	switch level {
	case "debug":
		logLevel = slog.LevelDebug
	case "warn":
		logLevel = slog.LevelWarn
	case "error":
		logLevel = slog.LevelError
	default:
		logLevel = slog.LevelInfo
	}

	var handler slog.Handler
	if format == "text" {
		handler = tint.NewTextHandler(os.Stdout, &tint.Options{
			Level:      logLevel,
			TimeFormat: time.Kitchen,
		})
	} else {
		handler = telemetry.NewJSONLogHandler(os.Stdout, logLevel, service, stage)
	}

	slog.SetDefault(slog.New(handler))
}

// logAuditDMLGuardStartup reports once at boot whether the database role can
// change Record entries. An install that connects as an owner or superuser has
// no database-level protection, and only this line and the health probe say so
// before a chain verification would.
func logAuditDMLGuardStartup(ctx context.Context, checker health.AuditDMLPrivilegeChecker, metrics *telemetry.Metrics) {
	if checker == nil {
		return
	}
	recordStatus := func(status string) {
		if metrics == nil || metrics.AuditDMLRestrictionStatus == nil {
			return
		}
		metrics.AuditDMLRestrictionStatus.Add(ctx, 1,
			otelmetric.WithAttributes(otelattr.String("status", status)))
	}
	restricted, err := checker.AuditEventsDMLRestricted(ctx)
	if err != nil {
		slog.Warn("audit DML restriction probe failed at startup",
			"error", err,
			"hint", "connect the app as the strait_app role, which cannot update or delete record_entries")
		recordStatus("degraded")
		return
	}
	if !restricted {
		slog.Warn("the database role can change record_entries",
			"status", "degraded",
			"hint", "connect the app as the strait_app role, or grant another role with record_restrict_role")
		recordStatus("degraded")
		return
	}
	slog.Info("record_entries is append-only for the database role", "status", "enforced")
	recordStatus("enforced")
}

// usageWork is the platform reason of the usage loops, named here because
// usage.go is not a wiring file and does not import the store.
var usageWork = store.PlatformScheduler
