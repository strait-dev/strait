package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"strait/internal/api"
	grpcserver "strait/internal/api/grpc"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/health"
	"strait/internal/queue"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/usage"
	"strait/internal/wake"
	"strait/internal/webhook"
	"strait/internal/workflow"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/lmittmann/tint"
	"github.com/redis/go-redis/v9"
	concpool "github.com/sourcegraph/conc/pool"
	otelattr "go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"
)

var version = "dev"
var commit = "none"
var date = "unknown"

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)

	code := run(ctx)
	cancel()
	os.Exit(code)
}

func run(ctx context.Context) int {
	if err := newRootCommand().ExecuteContext(ctx); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		return 1
	}
	return 0
}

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
	case "api", "worker", "all":
		// Standard modes — fall through to normal service startup.
	default:
		return fmt.Errorf("invalid mode %q: must be api, worker, or all", cfg.Mode)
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
	defer func() {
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
	defer func() {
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
	defer func() {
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
	// ClickHouse is never required for operational correctness — degrade gracefully.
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

	// DB pool must be deferred before the exporter so LIFO order ensures:
	// exporter.Stop() (flush + goroutine drain) runs before dbs.Close().
	waker := wake.New(slog.Default())
	dbs, err := connectDatabases(ctx, cfg, waker.Instrument)
	if err != nil {
		if chClient != nil {
			_ = chClient.Close()
		}
		return err
	}
	defer dbs.Close()
	defer startWaker(ctx, waker, dbs.app)()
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

	poolTuners, err := newPoolTuners(cfg, dbs)
	if err != nil {
		return err
	}

	// Run migrations
	if err := runMigrations(cfg.DatabaseURL, cfg.MigrationMode, cfg.MigrationLockTimeout); err != nil {
		return fmt.Errorf("run migrations: %w", err)
	}

	if err := store.CheckPlatformScope(ctx, dbs.app, dbs.platform); err != nil {
		return err
	}
	// Startup reads and the health probes span projects.
	startupCtx := store.PlatformContext(ctx, store.PlatformMonitoring)

	cacheWarmer, err := store.NewCacheWarmer(dbs.platform, slog.Default())
	if err != nil {
		return fmt.Errorf("init cache warmer: %w", err)
	}
	if err := cacheWarmer.Warm(ctx); err != nil {
		return fmt.Errorf("warm query cache: %w", err)
	}

	// Create dependencies.
	//
	// Statements go through the context routed Queries: on the request
	// transaction when the context holds one (rlsTxMiddleware names the project
	// on it), and otherwise through the scoped pool, which runs them under the
	// scope the context names. A context that names none reaches no tenant row.
	queries := store.NewWithContextRouting(dbs.scoped)
	if chClient != nil {
		queries.SetClickHouseDB(chClient.DB())
	}
	if err := setQueryKeys(queries, cfg); err != nil {
		return err
	}
	sealer, err := newSealer(ctx, cfg)
	if err != nil {
		return err
	}
	queries.SetSealer(sealer)
	bp := queue.NewBackpressure(dbs.scoped, queue.BackpressureConfig{
		DefaultMaxTokens:    cfg.BackpressureDefaultMaxTokens,
		DefaultRefillPerSec: cfg.BackpressureDefaultRefillPerSec,
		LocalLeaseSize:      cfg.BackpressureLocalLeaseSize,
	}, cfg.BackpressureEnabled)
	runWriter := queue.NewPostgresRunWriter(
		dbs.scoped,
		queue.WithBackpressureController(bp),
	)
	pub, rdb, err := connectRedis(ctx, cfg)
	if err != nil {
		return err
	}
	defer rdb.Close()
	// Runs first: the publisher's subscriptions must stop before their client.
	defer func() { _ = pub.Close() }()

	usageRT, err := newUsageRuntime(cfg, dbs.scoped, rdb)
	if err != nil {
		return err
	}
	q := queue.NewPgQueQueue(dbs.scoped, runWriter, queue.PgQueConfig{
		MaintenanceInterval: cfg.QueuePgQueMaintenanceInterval,
		RotationPeriod:      cfg.QueuePgQueRotationPeriod,
		Lease:               cfg.StaleThreshold,
		RunAdmission:        queue.UsageRunAdmission(usageRT.svc),
	})

	g := concpool.New().WithContext(ctx).WithFailFast()
	for _, tuner := range poolTuners {
		g.Go(tuner.Run)
	}
	cacheRegistry, cacheBus := startCacheBus(g, pub)
	goPlatform(g, store.PlatformScheduler, func(ctx context.Context) error {
		q.RunTicker(ctx)
		return nil
	})
	startUsageReconcile(g, usageRT)

	webhookOptions := []webhook.DeliveryWorkerOption{
		webhook.WithCircuitBreaker(webhook.NewRedisWebhookCircuitBreaker(rdb, true)),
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
	eventNotifier := webhook.NewEventNotifier(queries, slog.Default(), webhookOptions...)

	workflowEngine := workflow.NewWorkflowEngine(queries, q, slog.Default()).
		WithMaxNestingDepth(cfg.MaxWorkflowNestingDepth).
		WithMetrics(metrics).
		WithDefinitionCaches(workflow.WorkflowDefinitionCacheConfig{Redis: rdb, VersionTTL: cfg.VersionCacheTTL})
	stepCallback := workflow.NewStepCallback(queries, workflowEngine, slog.Default()).
		WithMetrics(metrics).
		WithDefinitionCaches(workflow.WorkflowDefinitionCacheConfig{Redis: rdb, VersionTTL: cfg.VersionCacheTTL})
	processor := workflow.NewProgressionProcessor(queries, stepCallback, workflow.ProgressionProcessorConfig{
		Interval: 100 * time.Millisecond,
		Limit:    100,
		Logger:   slog.Default(),
	})
	goPlatform(g, store.PlatformWorkflow, func(ctx context.Context) error {
		processor.Run(ctx)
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
	healthReg.Register(health.NewAuditProbe(queries))
	healthReg.Register(health.NewAuditDMLGuardProbe(queries))
	logAuditDMLGuardStartup(startupCtx, queries, metrics)

	var apiEncryptor api.Encryptor
	apiEncryptor, err = crypto.NewKeyRotatorFromStrings(cfg.EncryptionKey, cfg.EncryptionKeyOld...)
	if err != nil {
		return fmt.Errorf("ENCRYPTION_KEY or ENCRYPTION_KEY_OLD is not a usable key: %w", err)
	}

	// Startup safety checks prevent silent corruption when required queue
	// triggers or migrations are missing.
	if err := scheduler.EnsureQueueTriggersPresent(startupCtx, dbs.platform); err != nil {
		return fmt.Errorf("queue trigger check: %w", err)
	}
	if err := queries.CheckMigrationState(startupCtx, nil); err != nil {
		return fmt.Errorf("migration state: %w", err)
	}

	startWebhookWorker(g, cfg, eventNotifier)
	startNotificationWorker(g, cfg, queries, metrics)
	startBudgetRelease(g, cfg.Mode, usage.NewBudgets(usage.NewPGBudgetStore(queries), slog.Default()).WithEstimator(queries))
	startLogDrainWorker(g, cfg, queries, metrics)
	startDBWatchdog(g, cfg, dbs.platform)
	startQueueHealthSampler(g, dbs.platform)
	startDBPoolSampler(g, "app", dbs.app)
	startDBPoolSampler(g, "platform", dbs.platform)
	var chAnalytics api.AnalyticsStore
	if chClient != nil {
		chAnalytics = clickhouse.NewAnalyticsStore(chClient, clickhouse.NewPgHealthAdapter(dbs.scoped))
	}
	workerPlane, err := startGRPCServer(g, cfg, queries, pub, rdb, q, version, apiEncryptor,
		grpcserver.WithConnectionLimit(usage.NewConnectionLimiter(usageRT.svc, rdb)))
	if err != nil {
		return fmt.Errorf("starting grpc server: %w", err)
	}
	startAPIServer(apiServerDeps{
		group:              g,
		config:             cfg,
		queries:            queries,
		txPool:             dbs.scoped,
		db:                 dbs.scoped,
		appPool:            dbs.app,
		queue:              q,
		publisher:          pub,
		cacheRegistry:      cacheRegistry,
		cacheBus:           cacheBus,
		metricsHandler:     metricsHandler,
		metrics:            metrics,
		stepCallback:       stepCallback,
		workflowEngine:     workflowEngine,
		healthRegistry:     healthReg,
		redisClient:        rdb,
		encryptor:          apiEncryptor,
		analyticsStore:     chAnalytics,
		clickHouseExporter: chExporter,
		usage:              usageRT,
	})
	startWorker(workerRuntimeDeps{
		group:              g,
		config:             cfg,
		queries:            queries,
		txPool:             dbs.scoped,
		dbPool:             dbs.platform,
		queue:              q,
		backpressure:       bp,
		publisher:          pub,
		cacheRegistry:      cacheRegistry,
		cacheBus:           cacheBus,
		redisClient:        rdb,
		metrics:            metrics,
		stepCallback:       stepCallback,
		workflowEngine:     workflowEngine,
		healthRegistry:     healthReg,
		clickHouseExporter: chExporter,
		workerPlane:        workerPlane,
		encryptor:          apiEncryptor,
		usage:              usageRT,
	})
	startProfilingServer(g, cfg, rdb, metrics, version)

	if err := g.Wait(); err != nil {
		return fmt.Errorf("services: %w", err)
	}

	slog.Info("strait stopped")
	return nil
}

// startExporter starts the analytics exporter on a context the shutdown signal does not end:
// runs that finish during the drain still enqueue records, and the deferred Stop sends them.
func startExporter(ctx context.Context, exporter interface{ Start(context.Context) }) {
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

// databases are the server's connections. A statement through scoped goes to the
// platform pool when its context says it spans projects, and otherwise to app,
// under the project the context names. Code that holds platform directly reaches
// every project, so only background work does.
type databases struct {
	app      *pgxpool.Pool
	platform *pgxpool.Pool
	scoped   *store.ScopedPool
}

// connectDatabases opens both pools, sized to share DB_MAX_CONNS.
func connectDatabases(ctx context.Context, cfg *config.Config, instrument ...func(*pgxpool.Config)) (databases, error) {
	appShare, platformShare := store.PoolShares(cfg)

	appConfig, err := store.NewPoolConfig(cfg)
	if err != nil {
		return databases{}, err
	}
	appConfig.MaxConns, appConfig.MinConns = appShare.Max, appShare.Min
	platformConfig, err := store.NewPlatformPoolConfig(cfg)
	if err != nil {
		return databases{}, err
	}
	platformConfig.MaxConns, platformConfig.MinConns = platformShare.Max, platformShare.Min

	app, err := connectPool(ctx, cfg, "app", appConfig, instrument...)
	if err != nil {
		return databases{}, err
	}
	platform, err := connectPool(ctx, cfg, "platform", platformConfig, instrument...)
	if err != nil {
		app.Close()
		return databases{}, fmt.Errorf("platform pool: %w", err)
	}
	return databases{app: app, platform: platform, scoped: store.NewScopedPool(app, platform)}, nil
}

func (d databases) Close() {
	d.platform.Close()
	d.app.Close()
}

// goPlatform runs a background service on g with a context that spans projects
// for reason. Request serving never starts from one of these contexts.
func goPlatform(g *concpool.ContextPool, reason store.PlatformReason, service func(context.Context) error) {
	g.Go(func(ctx context.Context) error {
		return service(store.PlatformContext(ctx, reason))
	})
}

// newPoolTuners watches both pools against the share each was given.
func newPoolTuners(cfg *config.Config, dbs databases) ([]*store.PoolTuner, error) {
	appShare, platformShare := store.PoolShares(cfg)
	app, err := store.NewPoolTuner(dbs.app, slog.Default(), appShare.Max, appShare.Min)
	if err != nil {
		return nil, fmt.Errorf("init app pool tuner: %w", err)
	}
	platform, err := store.NewPoolTuner(dbs.platform, slog.Default(), platformShare.Max, platformShare.Min)
	if err != nil {
		return nil, fmt.Errorf("init platform pool tuner: %w", err)
	}
	return []*store.PoolTuner{app.Named("app"), platform.Named("platform")}, nil
}
