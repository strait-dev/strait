package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/leonardomso/tick"
	"github.com/lmittmann/tint"
	"github.com/redis/go-redis/v9"
	otelattr "go.opentelemetry.io/otel/attribute"
	otelmetric "go.opentelemetry.io/otel/metric"

	"strait/internal/bigvalue"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/eventfilter"
	"strait/internal/health"
	"strait/internal/pipelines"
	"strait/internal/projects"
	"strait/internal/queue"
	"strait/internal/rest"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/wake"
)

// serveCommand is the command that runs the server.
const serveCommand = "serve"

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

// runServe builds what the components share, then runs those of the mode. The
// reverse order of its defers is the shutdown order.
//
//nolint:cyclop,gocognit,gocyclo,maintidx // one startup sequence, read top to bottom
func runServe(ctx context.Context, modeOverride string) error {
	cfg, err := config.LoadForMode(modeOverride)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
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
		//nolint:contextcheck // Sentry calls the hooks of its client with no context.
		shutdownSentry, err := telemetry.InitSentry(telemetry.SentryConfig{
			DSN:                     cfg.SentryDSN,
			Environment:             cfg.SentryEnvironment,
			Release:                 release,
			TracesSampleRate:        cfg.SentryTracesSampleRate,
			Debug:                   cfg.SentryDebug,
			MaxBreadcrumbs:          cfg.SentryMaxBreadcrumbs,
			MaxSpans:                cfg.SentryMaxSpans,
			MaxErrorDepth:           cfg.SentryMaxErrorDepth,
			Mode:                    cfg.Mode,
			Region:                  cfg.DefaultRegion,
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

	taskHook, err := telemetry.TaskHook()
	if err != nil {
		return fmt.Errorf("init task hook: %w", err)
	}
	ctx = tick.WithHook(ctx, taskHook)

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

	chClient := connectClickHouse(ctx, cfg)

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
	}

	// Run migrations
	if err := runMigrations(sessionURL(cfg), cfg.MigrationMode, cfg.MigrationLockTimeout); err != nil { //nolint:contextcheck // migrations are bounded by their own lock timeout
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
	pub, rdb, err := connectRedis(ctx, cfg, taskHook)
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

	// Pipeline progression runs on the path of whoever drives it.
	definitions := pipelines.NewDefinitionCache(pipelines.PipelineDefinitionCacheConfig{Redis: rdb, VersionTTL: cfg.VersionCacheTTL})
	values, err := newBigValues(ctx, cfg, pools)
	if err != nil {
		return err
	}
	newPipelines := func(path dataPath, values *bigvalue.Values) pipelineRuntime {
		engine := pipelines.NewPipelineEngine(path.queries, path.queue, slog.Default()).
			WithMaxNestingDepth(cfg.MaxPipelineNestingDepth).
			WithMetrics(metrics).
			WithDefinitionCache(definitions)
		if values.Configured() {
			engine.WithValues(values)
		}
		callback := pipelines.NewStepCallback(path.queries, engine, slog.Default()).
			WithMetrics(metrics).
			WithDefinitionCache(definitions).
			WithWaitFilter(eventfilter.Eval).
			WithHandoffGroups()
		return pipelineRuntime{engine: engine, callback: callback}
	}
	apiPipelines := newPipelines(paths.api, values.api)
	dispatchPipelines := newPipelines(paths.dispatch, values.dispatch)
	timerPipelines := newPipelines(paths.timer, values.timer)
	backgroundPipelines := newPipelines(paths.background, values.background)

	// All four paths end runs, so they share one job dependents cache and its listener.
	dependents := dispatchPipelines.callback.WithJobDependentsCache()
	apiPipelines.callback.ShareJobDependentsCache(dependents)
	timerPipelines.callback.ShareJobDependentsCache(dependents)
	backgroundPipelines.callback.ShareJobDependentsCache(dependents)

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

	var apiEncryptor rest.Encryptor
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

	logPostgresSettings(ctx, paths.background.queries)
	var chAnalytics rest.AnalyticsStore
	if chClient != nil {
		chAnalytics = clickhouse.NewAnalyticsStore(chClient, clickhouse.NewPgHealthAdapter(pools.analyticsDB))
	}
	cacheRegistry, cacheBus := newCacheBus(pub)
	apiWorkflows, err := newWorkflows(paths.api.queries, cfg, paths.api.queue)
	if err != nil {
		return err
	}
	apiApprovals, err := newApprovals(paths.api.queries, apiPipelines.callback, true)
	if err != nil {
		return err
	}
	apiDeps := apiServerDeps{
		config:             cfg,
		queries:            paths.api.queries,
		txPool:             paths.api.db,
		pools:              pools,
		analyticsDB:        pools.analyticsDB,
		queue:              paths.api.queue,
		publisher:          pub,
		cacheRegistry:      cacheRegistry,
		cacheBus:           cacheBus,
		metricsHandler:     metricsHandler,
		metrics:            metrics,
		taskHook:           taskHook,
		stepCallback:       apiPipelines.callback,
		pipelineEngine:     apiPipelines.engine,
		healthRegistry:     healthReg,
		redisClient:        rdb,
		encryptor:          apiEncryptor,
		approvals:          apiApprovals,
		workflows:          apiWorkflows,
		analyticsStore:     chAnalytics,
		clickHouseExporter: chExporter,
		usage:              usageRT,
		logDrainAllow:      logDrainAllow,
		values:             values.api,
	}
	workerDeps := workerRuntimeDeps{
		config:      cfg,
		queries:     paths.background.queries,
		txPool:      paths.background.db,
		db:          paths.background.db,
		analyticsDB: pools.analyticsDB,
		dispatch: pathRuntime{
			dataPath: paths.dispatch, engine: dispatchPipelines.engine, stepCallback: dispatchPipelines.callback,
		},
		timer: pathRuntime{
			dataPath: paths.timer, engine: timerPipelines.engine, stepCallback: timerPipelines.callback,
		},
		queue:              paths.background.queue,
		backpressure:       bp,
		publisher:          pub,
		cacheRegistry:      cacheRegistry,
		cacheBus:           cacheBus,
		redisClient:        rdb,
		metrics:            metrics,
		stepCallback:       backgroundPipelines.callback,
		pipelineEngine:     backgroundPipelines.engine,
		healthRegistry:     healthReg,
		clickHouseExporter: chExporter,
		encryptor:          apiEncryptor,
		usage:              usageRT,
		values:             values,
	}
	workerDeps.sloEvaluator = newSLOEvaluator(paths.background.queries)
	workerDeps.lateResults = &lateResultFinalizer{}

	server := &process{
		cfg:            cfg,
		pools:          pools,
		paths:          paths,
		publisher:      pub,
		redis:          rdb,
		backpressure:   bp,
		cacheRegistry:  cacheRegistry,
		cacheBus:       cacheBus,
		dependents:     dependents,
		usage:          usageRT,
		encryptor:      apiEncryptor,
		logDrainAllow:  logDrainAllow,
		analytics:      chExporter,
		metrics:        metrics,
		metricsHandler: metricsHandler,
		taskHook:       taskHook,
		health:         healthReg,
		httpAPI:        apiDeps,
		runtime:        workerDeps,
	}
	if err := server.serve(ctx, componentsOf(cfg.Mode)); err != nil {
		return err
	}

	slog.Info("strait stopped")
	return nil
}

// clickHouseStartTimeout bounds how long a ClickHouse that does not answer holds up the start.
const clickHouseStartTimeout = 10 * time.Second

// connectClickHouse returns the client, or nil when none is configured. Runs never need ClickHouse, so a
// server that is down does not stop the start: the export and the analytics reads keep the client, make
// the tables when the server answers, and need no restart.
func connectClickHouse(ctx context.Context, cfg *config.Config) *clickhouse.Client {
	client, err := clickhouse.New(clickhouse.Config{
		URL:          cfg.ClickHouseURL,
		Database:     cfg.ClickHouseDatabase,
		Enabled:      cfg.ClickHouseEnabled,
		MaxOpenConns: 10,
		MaxIdleConns: 5,
	}, slog.Default())
	if err != nil {
		slog.Error("clickhouse client cannot be made, this process exports nothing and answers no analytics", "error", err)
		return nil
	}
	if client == nil {
		return nil
	}
	pingCtx, cancel := context.WithTimeout(ctx, clickHouseStartTimeout)
	defer cancel()
	err = client.Ping(pingCtx)
	if err == nil {
		err = client.EnsureSchema(ctx)
	}
	if err != nil {
		slog.Warn("clickhouse unavailable at start, the export waits for it and analytics reads say so", "error", err)
		return client
	}
	slog.Info("clickhouse enabled", "database", cfg.ClickHouseDatabase)
	return client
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

// runSeedDev opens the pools of cfg as serve does and runs the development seed on the API path, under the scope of
// the operator: the seed reads every tenant to see that there is none. It prints the seed on stdout and logs nothing
// there.
func runSeedDev(ctx context.Context, cfg *config.Config, stdout io.Writer) error {
	pools, err := connectDatabasePools(ctx, cfg)
	if err != nil {
		return err
	}
	defer pools.Close()
	if err := pools.checkScopes(ctx); err != nil {
		return err
	}
	queries := store.NewWithContextRouting(pools.apiDB)
	seed, err := projects.SeedDevelopment(store.PlatformContext(ctx, store.PlatformOperator), queries, time.Now())
	if err != nil {
		return err
	}
	slog.InfoContext(ctx, "seeded the development instance", "organization_id", seed.OrganizationID, "project_id", seed.ProjectID)
	return writeSeedResult(stdout, seed)
}
