package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/exaring/otelpgx"
	"github.com/jackc/pgx/v5/multitracer"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/leonardomso/tick"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/approvals"
	"strait/internal/bigvalue"
	straitcache "strait/internal/cache"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/deadletter"
	"strait/internal/debug"
	"strait/internal/domain"
	"strait/internal/eventfilter"
	"strait/internal/events"
	"strait/internal/health"
	"strait/internal/httputil"
	"strait/internal/insights"
	"strait/internal/logdrain"
	"strait/internal/notification"
	"strait/internal/pgtuning"
	"strait/internal/pipelines"
	"strait/internal/projects"
	"strait/internal/pubsub"
	"strait/internal/queue"
	"strait/internal/ratelimit"
	"strait/internal/record"
	"strait/internal/redisadapter"
	"strait/internal/rest"
	"strait/internal/runs"
	"strait/internal/scheduler"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/usage"
	"strait/internal/wake"
	"strait/internal/webhook"
	"strait/internal/worker"
	"strait/internal/workers"
	"strait/internal/workflows"
)

const (
	logDrainRetryDelay    = 500 * time.Millisecond
	logDrainRetryMaxDelay = 2 * time.Second
	samplerInterval       = 15 * time.Second
	queueHealthInterval   = 30 * time.Second
	anomalyCheckInterval  = 15 * time.Minute
)

func shutdownReason(err error) string {
	if err == nil {
		return "graceful"
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout"
	}
	return "forced"
}

func logWorkerShutdownStart(logger *slog.Logger, startedAt time.Time, inFlightRuns int64, drainTimeout time.Duration) {
	if logger == nil {
		logger = slog.Default()
	}
	logger.Info("worker shutdown initiated",
		"shutdown_started_at", startedAt.UTC().Format(time.RFC3339Nano),
		"in_flight_runs", inFlightRuns,
		"drain_timeout", drainTimeout.String(),
	)
}

func logWorkerShutdownComplete(logger *slog.Logger, metrics *telemetry.Metrics, completedAt time.Time, runsDrained int64, reason string, err error) {
	if logger == nil {
		logger = slog.Default()
	}
	if reason == "" {
		reason = shutdownReason(err)
	}

	if err != nil {
		logger.Warn("worker shutdown completed with warning",
			"shutdown_completed_at", completedAt.UTC().Format(time.RFC3339Nano),
			"runs_drained", runsDrained,
			"reason", reason,
			"error", err,
		)
	} else {
		logger.Info("worker shutdown completed",
			"shutdown_completed_at", completedAt.UTC().Format(time.RFC3339Nano),
			"runs_drained", runsDrained,
			"reason", reason,
		)
	}

	if metrics != nil {
		metrics.ShutdownTotal.Add(context.Background(), 1, metric.WithAttributes(attribute.String("reason", reason)))
	}
}

func logProfilingStartup(logger *slog.Logger, cfg *config.Config) {
	if logger == nil {
		logger = slog.Default()
	}
	if cfg == nil || !cfg.ProfilingEnabled {
		logger.Info("pprof profiling disabled")
		return
	}

	args := []any{
		"profiling_secret_configured", cfg.ProfilingSecret != "",
		"cidr_allowlist_configured", len(cfg.ProfilingAllowedCIDRs) > 0,
		"api_listener", profilingAPIListenerEnabled(cfg),
		"management_listener", profilingManagementListenerEnabled(cfg),
		"mutex_fraction", cfg.ProfilingMutexFraction,
		"block_rate", cfg.ProfilingBlockRate,
		"cpu_profile_max_seconds", debug.MaxPprofProfileSeconds,
	}
	if profilingManagementListenerEnabled(cfg) {
		args = append(args, "management_bind_addr", profilingManagementAddr(cfg))
	}
	logger.Warn("pprof profiling enabled", args...)
}

// connectDatabase creates and verifies a Postgres connection pool of
// DB_MAX_CONNS connections.
func connectDatabase(ctx context.Context, cfg *config.Config, instrument ...func(*pgxpool.Config)) (*pgxpool.Pool, error) {
	poolConfig, err := store.NewPoolConfig(cfg)
	if err != nil {
		return nil, err
	}
	return connectPool(ctx, cfg, poolConfig, instrument...)
}

// connectPool opens and verifies a pool, whose config each instrument may
// extend. It retries with exponential backoff up to 5 times on transient
// failures.
func connectPool(
	ctx context.Context,
	cfg *config.Config,
	poolConfig *pgxpool.Config,
	instrument ...func(*pgxpool.Config),
) (*pgxpool.Pool, error) {
	if cfg.DBTraceStatements {
		poolConfig.ConnConfig.Tracer = multitracer.New(otelpgx.NewTracer(), telemetry.SentryPGXTracer{})
	}
	for _, hook := range instrument {
		hook(poolConfig)
	}

	const maxRetries = 5
	var (
		dbPool *pgxpool.Pool
		err    error
	)
	for attempt := range maxRetries {
		dbPool, err = pgxpool.NewWithConfig(ctx, poolConfig)
		if err != nil {
			slog.Warn("failed to connect to postgres, retrying",
				"attempt", attempt+1,
				"max_retries", maxRetries,
				"error", err,
			)
			if err := retrySleep(ctx, attempt); err != nil {
				return nil, fmt.Errorf("connect to postgres cancelled: %w", err)
			}
			continue
		}

		if err := dbPool.Ping(ctx); err != nil {
			dbPool.Close()
			slog.Warn("failed to ping postgres, retrying",
				"attempt", attempt+1,
				"max_retries", maxRetries,
				"error", err,
			)
			if err := retrySleep(ctx, attempt); err != nil {
				return nil, fmt.Errorf("ping postgres cancelled: %w", err)
			}
			continue
		}

		if err := store.CheckPoolTimeouts(ctx, dbPool, cfg); err != nil {
			slog.Warn("database timeouts are not applied to pooled connections", "error", err,
				"pgbouncer_mode", cfg.DBPgBouncerMode)
		}

		logPoolConnected(cfg, poolConfig)
		return dbPool, nil
	}

	return nil, fmt.Errorf("connect to postgres: failed after %d retries: %w", maxRetries, err)
}

func logPoolConnected(cfg *config.Config, poolConfig *pgxpool.Config) {
	slog.Info("connected to postgres",
		"application_name", poolConfig.ConnConfig.RuntimeParams["application_name"],
		"max_conns", poolConfig.MaxConns,
		"min_conns", poolConfig.MinConns,
		"max_conn_lifetime", cfg.DBMaxConnLifetime,
		"max_conn_idle_time", cfg.DBMaxConnIdleTime,
		"health_check_period", cfg.DBHealthCheckPeriod,
	)
}

// setQueryKeys gives queries the keys that open stored secrets and sign Record
// entries, and the attempts of the job webhook that the end of a run writes. Every Queries that
// appends to the Record or ends a run needs them.
func setQueryKeys(queries *store.Queries, cfg *config.Config) error {
	queries.SetSecretEncryptionKey(cfg.SecretEncryptionKey)
	queries.SetOldSecretEncryptionKeys(cfg.EncryptionKeyOld)
	queries.SetWebhookMaxAttempts(cfg.WebhookMaxAttempts)
	if cfg.InternalSecret == "" {
		return nil
	}
	auditKey, err := store.DeriveAuditSigningKey(cfg.InternalSecret)
	if err != nil {
		return fmt.Errorf("derive audit signing key: %w", err)
	}
	queries.SetAuditSigningKey(auditKey)
	return nil
}

// purgePoolConns is all the scheduler's one purge loop needs.
const purgePoolConns = 2

// newProjectPurger builds the purge of deleted projects. With DATABASE_PURGE_URL
// it also removes their Records, on a pool of its own as the strait_purge role;
// without it they are kept. The returned func closes that pool.
func newProjectPurger(ctx context.Context, cfg *config.Config, queries *store.Queries) (projects.Purger, func(), error) {
	purger := projects.NewPurger(queries)
	if cfg.DatabasePurgeURL == "" {
		slog.Info("records of purged projects are kept: DATABASE_PURGE_URL is not set")
		return purger, func() {}, nil
	}
	purgeCfg := *cfg
	purgeCfg.DatabaseURL = cfg.DatabasePurgeURL
	purgeCfg.DBMaxConns = purgePoolConns
	purgeCfg.DBMinConns = 0
	dbPool, err := connectDatabase(ctx, &purgeCfg)
	if err != nil {
		return projects.Purger{}, nil, fmt.Errorf("connect with DATABASE_PURGE_URL: %w", err)
	}
	records := store.New(dbPool)
	if err := setQueryKeys(records, cfg); err != nil {
		dbPool.Close()
		return projects.Purger{}, nil, err
	}
	return purger.WithRecordStore(records), dbPool.Close, nil
}

// connectProbeDatabase opens the one connection the database health check runs
// on. Its own pool means a node whose request pool is full still answers its
// probes, so load does not take nodes out of rotation.
func connectProbeDatabase(ctx context.Context, cfg *config.Config) (*pgxpool.Pool, error) {
	probeCfg := *cfg
	probeCfg.DBMaxConns = 1
	probeCfg.DBMinConns = 1
	dbPool, err := connectDatabase(ctx, &probeCfg)
	if err != nil {
		return nil, fmt.Errorf("connect the health probe: %w", err)
	}
	return dbPool, nil
}

// connectRedis creates and verifies the required Redis client for pub/sub.
// It retries with exponential backoff up to 5 times on transient failures.
func connectRedis(ctx context.Context, cfg *config.Config, taskHook *tick.Hook) (pubsub.Publisher, *redis.Client, error) {
	rdb, err := pubsub.NewRedisClient(cfg.RedisURL, cfg.RedisSentinelMaster, cfg.RedisSentinelAddrs, pubsub.RedisPoolOptions{
		PoolSize:        cfg.RedisPoolSize,
		MinIdleConns:    cfg.RedisMinIdleConns,
		ReadTimeout:     cfg.RedisReadTimeout,
		WriteTimeout:    cfg.RedisWriteTimeout,
		ConnMaxLifetime: cfg.RedisConnMaxLifetime,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("create redis client: %w", err)
	}

	const maxRetries = 5
	for attempt := range maxRetries {
		if err := rdb.Ping(ctx).Err(); err != nil {
			slog.Warn("failed to ping redis, retrying",
				"attempt", attempt+1,
				"max_retries", maxRetries,
				"error", err,
			)
			if err := retrySleep(ctx, attempt); err != nil {
				return nil, nil, fmt.Errorf("ping redis cancelled: %w", err)
			}
			continue
		}

		if cfg.RedisSentinelMaster != "" {
			slog.Info("connected to redis via sentinel", "master", cfg.RedisSentinelMaster)
		} else {
			slog.Info("connected to redis")
		}
		rdb.AddHook(telemetry.RedisBreadcrumbHook{})
		rdb.AddHook(telemetry.NewRedisMetricsHook("default", rdb))
		// Added last, so the metrics hook also counts the calls it refuses.
		rdb.AddHook(redisadapter.New(redisadapter.Config{ //nolint:contextcheck // breaker state changes have no caller context
			CallTimeout:        cfg.RedisCallTimeout,
			GuardedCallTimeout: cfg.RedisGuardedCallTimeout,
			PatientCallTimeout: cfg.RedisReadTimeout,
			Failures:           cfg.RedisBreakerFailures,
			Cooldown:           cfg.RedisBreakerCooldown,
			Connections:        rdb.Options().PoolSize,
		}))
		pub := pubsub.NewRedisPublisher(rdb, pubsub.WithTaskHook(taskHook))
		return pub, rdb, nil
	}

	return nil, nil, fmt.Errorf("ping redis: failed after %d retries", maxRetries)
}

// retrySleep sleeps with exponential backoff: 1s, 2s, 4s, 8s, 16s.
// Returns an error if the context is cancelled during the sleep.
func retrySleep(ctx context.Context, attempt int) error {
	delay := min(time.Second<<uint(max(attempt, 0)), 16*time.Second)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}

// newOutboxRelay wires the event outbox relay. A sink that is not configured is
// left nil: a typed nil in an interface would read as configured.
func newOutboxRelay(deps workerRuntimeDeps) (*events.Relay, error) {
	cfg := deps.config
	directURL := sessionURL(cfg)
	relayCfg := events.Config{
		Store: events.NewStore(deps.queries),
		Dial: func(ctx context.Context) (events.Listener, error) {
			listener, err := store.DialOutboxListener(ctx, directURL)
			if err != nil {
				return nil, err
			}
			return listener, nil
		},
		WebhookMaxAttempts: cfg.WebhookMaxAttempts,
		BatchSize:          cfg.OutboxRelayBatchSize,
		Logger:             slog.Default(),
	}
	if deps.publisher != nil {
		relayCfg.Realtime = deps.publisher
	}
	if deps.cacheBus != nil {
		relayCfg.Cache = deps.cacheBus
	}
	if deps.redisClient != nil {
		ttls := barrierTTLs(cfg)
		relayCfg.Barrier = straitcache.NewBarrierWriter(deps.redisClient, ttls)
		relayCfg.Permissions = straitcache.NewProjectEntries(deps.redisClient, permissionNamespace, ttls[permissionNamespace])
	}
	if deps.sloEvaluator != nil {
		relayCfg.SLO = deps.sloEvaluator
	}
	relayCfg.ExportConfigured = cfg.ClickHouseEnabled && cfg.ClickHouseExportEnabled
	if deps.clickHouseExporter != nil {
		relayCfg.Analytics = deps.clickHouseExporter
	}
	if deps.auditDrain != nil {
		relayCfg.Drain = deps.auditDrain
	}
	return events.NewRelay(relayCfg)
}

// permissionNamespace holds the permission entries of internal/rest in Redis.
const permissionNamespace = "permission"

// defaultPermissionCacheTTL is the lifetime internal/rest gives a permission
// entry when PERMISSION_CACHE_TTL is unset.
const defaultPermissionCacheTTL = 30 * time.Second

// barrierTTLs are the namespaces whose staleness is a risk to access, each with
// a barrier lifetime past the TTL of the tier that holds its entries. The tiers
// are in internal/rest, which falls back to the same defaults.
func barrierTTLs(cfg *config.Config) map[string]time.Duration {
	permission := cfg.PermissionCacheTTL
	if permission <= 0 {
		permission = defaultPermissionCacheTTL
	}
	return map[string]time.Duration{
		permissionNamespace: max(2*permission, time.Minute),
		"authn_keys":        max(2*cfg.APIKeyCacheTTL, time.Minute),
	}
}

// sessionURL is where everything that needs a server session of its own connects:
// migrations, and the sessions that listen for wakes, which are the relay's, the
// executors', the timer leader's and the due run leader's. LISTEN, like an advisory lock, belongs to one
// server session, which a transaction-mode pooler does not keep, so the direct URL
// wins when one is set.
func sessionURL(cfg *config.Config) string {
	return cmp.Or(cfg.DatabaseDirectURL, cfg.DatabaseURL)
}

func startOutboxRelay(deps workerRuntimeDeps) {
	deps.auditDrain = buildAuditSIEMDrain(deps.config, deps.metrics)
	goPlatform(deps.group, "outbox relay", store.PlatformRelay, func(ctx context.Context) error {
		// The drain outlives the relay's context: it is flushed once the relay
		// has stopped feeding it.
		deps.auditDrain.Start(context.WithoutCancel(ctx))
		defer stopAuditSIEMDrain(context.WithoutCancel(ctx), deps.auditDrain)
		relay, err := newOutboxRelay(deps)
		if err != nil {
			return fmt.Errorf("start outbox relay: %w", err)
		}
		return relay.Run(ctx)
	})
}

func newSLOEvaluator(queries *store.Queries) *scheduler.SLOEvaluator {
	return scheduler.NewSLOEvaluator(queries, slog.Default(),
		scheduler.WithSLOEvaluatorAdvisoryLocker(queries),
	)
}

// startJobDependentsListener drops the cached dependents of a job when another
// process changes them.
func startJobDependentsListener(g *serviceGroup, cfg *config.Config, dependents *pipelines.StepCallback) {
	goPlatform(g, "job dependents listener", store.PlatformPipeline, func(ctx context.Context) error {
		dependents.ListenForJobDependencies(ctx, sessionURL(cfg))
		return nil
	})
}

// newEventNotifier builds the worker that delivers webhooks.
func newEventNotifier(p *process) *webhook.DeliveryWorker {
	cfg := p.cfg
	webhookBreaker := webhook.NewRedisWebhookCircuitBreaker(p.redis, true)
	if err := p.metrics.ObserveWebhookBreakers(otel.Meter("strait"), webhookBreaker); err != nil {
		slog.Warn("failed to register webhook breaker metrics", "error", err)
	}
	webhookOptions := []webhook.DeliveryWorkerOption{
		webhook.WithCircuitBreaker(webhookBreaker),
		webhook.WithMetrics(p.metrics),
		webhook.WithMaxPayloadBytes(cfg.WebhookMaxPayloadBytes),
		webhook.WithConcurrency(cfg.WebhookConcurrency),
		webhook.WithHostConcurrency(cfg.WebhookHostConcurrency),
		webhook.WithChExporter(p.analytics),
		webhook.WithAllowPrivateEndpoints(cfg.AllowPrivateEndpoints),
		webhook.WithRequireTLS(cfg.WebhookRequireTLS),
		webhook.WithHTTPTransport(cfg.WebhookTimeout, cfg.WebhookIdleConnTimeout, cfg.WebhookMaxIdleConns, cfg.WebhookMaxIdleConnsPerHost),
		webhook.WithBatchByURL(cfg.WebhookBatchEnabled),
		webhook.WithMaxBatchSize(cfg.WebhookMaxBatchSize),
		webhook.WithProjectWebhookSecrets(p.paths.background.queries),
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
	return webhook.NewEventNotifier(p.paths.background.queries, slog.Default(), webhookOptions...)
}

func startWebhookWorker(g *serviceGroup, cfg *config.Config, eventNotifier *webhook.DeliveryWorker) {
	goPlatform(g, "webhook delivery", store.PlatformDelivery, func(ctx context.Context) error {
		return eventNotifier.RunWorker(ctx, webhook.DefaultPollInterval)
	})

	// A committed delivery wakes this node's worker at once. The poll covers a
	// lost wake and the deliveries that fall due later.
	listener := queue.NewQueueNotifier(sessionURL(cfg), slog.Default()).ForChannel(wake.WebhookQueue)
	g.Go("webhook wakes", func(ctx context.Context) error {
		listener.Run(ctx)
		return nil
	})
	g.Go("webhook wake forwarding", func(ctx context.Context) error {
		forwardWakes(ctx, listener.Wake(), eventNotifier.Wake)
		return nil
	})

	goPlatform(g, "webhook drain", store.PlatformDelivery, func(ctx context.Context) error {
		<-ctx.Done()
		slog.Info("draining webhook delivery worker")
		drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.WorkerDrainTimeout)
		defer drainCancel()
		if err := eventNotifier.Shutdown(drainCtx); err != nil {
			return err
		}
		slog.Info("webhook delivery worker drained")
		return nil
	})
}

// forwardWakes calls wakeWorker for every wake until ctx ends.
func forwardWakes(ctx context.Context, wakes <-chan struct{}, wakeWorker func()) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-wakes:
			wakeWorker()
		}
	}
}

func startNotificationWorker(g *serviceGroup, cfg *config.Config, queries *store.Queries, metrics *telemetry.Metrics) {
	guard := httputil.AllowPrivate(cfg.AllowPrivateEndpoints).WithRequireTLS(cfg.WebhookRequireTLS)
	httpClient := &http.Client{
		Timeout:   15 * time.Second,
		Transport: httputil.NewExternalTransport(guard),
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	notifWorker := notification.NewWorkerWithEmail(
		queries,
		httpClient,
		guard,
		newEmailClient(cfg),
		cfg.ResendFromEmail,
	)
	if metrics != nil {
		notifWorker.WithDeliveriesCounter(metrics.NotificationDeliveriesTotal)
	}

	// A committed notification wakes this node's worker at once. The poll covers
	// a lost wake and the retries.
	listener := queue.NewQueueNotifier(sessionURL(cfg), slog.Default()).ForChannel(wake.NotificationQueue)
	g.Go("notification wakes", func(ctx context.Context) error {
		listener.Run(ctx)
		return nil
	})
	g.Go("notification wake forwarding", func(ctx context.Context) error {
		forwardWakes(ctx, listener.Wake(), notifWorker.Wake)
		return nil
	})

	goPlatform(g, "notification delivery", store.PlatformDelivery, func(ctx context.Context) error {
		notifWorker.Start(ctx)
		<-ctx.Done()
		slog.Info("stopping notification worker")
		notifWorker.Stop() //nolint:contextcheck // ctx has ended, and the grace period of the worker ends its sends
		slog.Info("notification worker stopped")
		return nil
	})
}

// newEmailClient returns the Resend transport when RESEND_API_KEY is set and
// nil otherwise. A nil client leaves the email channel without a sender, so
// its deliveries end failed with a stated reason.
func newEmailClient(cfg *config.Config) notification.EmailClient {
	if cfg == nil || cfg.ResendAPIKey == "" {
		slog.Info("email notification transport not configured; email channels cannot be created")
		return nil
	}
	client, err := notification.NewResendClient(cfg.ResendAPIKey)
	if err != nil {
		slog.Warn("email notification transport disabled", "error", err)
		return nil
	}
	return client
}

// parseLogDrainAllowlist reads LOG_DRAIN_ALLOWED_PRIVATE_HOSTS, the private
// destinations a log drain may reach. It runs once at startup and its result is
// handed to the API server and the log drain worker. A bad entry refuses the
// start and names the setting, as a bad CORS origin does, so nothing downstream
// has to decide what to do with a list it cannot read. No entries is a nil list,
// which refuses every private destination.
func parseLogDrainAllowlist(cfg *config.Config) (*httputil.PrivateAllowlist, error) {
	allow, err := httputil.ParsePrivateAllowlist(cfg.LogDrainAllowedPrivateHosts)
	if err != nil {
		return nil, &domain.ConfigError{Field: "LOG_DRAIN_ALLOWED_PRIVATE_HOSTS", Message: err.Error()}
	}
	return allow, nil
}

func startLogDrainWorker(g *serviceGroup, cfg *config.Config, allow *httputil.PrivateAllowlist, queries *store.Queries, metrics *telemetry.Metrics) {
	svc := logdrain.NewService(httputil.Allowing(allow)).WithRetryBackoff(logDrainRetryDelay, logDrainRetryMaxDelay)
	w := logdrain.NewWorker(queries, svc, cfg.LogDrainWorkerInterval)
	if metrics != nil {
		w.WithEventsCounter(metrics.LogDrainEventsTotal)
	}

	goPlatform(g, "log drain delivery", store.PlatformDelivery, func(ctx context.Context) error {
		w.Run(ctx)
		return nil
	})

	// A committed feed wakes this node's worker at once. The poll covers a lost
	// wake and the drains that are waiting to try again.
	listener := queue.NewQueueNotifier(sessionURL(cfg), slog.Default()).ForChannel(wake.LogDrainQueue)
	g.Go("log drain wakes", func(ctx context.Context) error {
		listener.Run(ctx)
		return nil
	})
	g.Go("log drain wake forwarding", func(ctx context.Context) error {
		forwardWakes(ctx, listener.Wake(), w.Wake)
		return nil
	})

	g.Go("log drain stop", func(ctx context.Context) error {
		<-ctx.Done()
		slog.Info("stopping log drain worker")
		w.Stop()
		slog.Info("log drain worker stopped")
		return nil
	})
}

type apiServerDeps struct {
	group   *serviceGroup
	config  *config.Config
	queries *store.Queries
	txPool  store.TxBeginner
	// pools are the ones requests wait on.
	pools              *databasePools
	analyticsDB        *store.ScopedPool
	queue              *queue.PgQueQueue
	publisher          pubsub.Publisher
	cacheRegistry      *straitcache.Registry
	cacheBus           *straitcache.Bus
	metricsHandler     http.Handler
	metrics            *telemetry.Metrics
	taskHook           *tick.Hook
	stepCallback       *pipelines.StepCallback
	pipelineEngine     *pipelines.PipelineEngine
	healthRegistry     *health.Registry
	redisClient        *redis.Client
	encryptor          rest.Encryptor
	approvals          rest.ApprovalService
	workflows          *workflows.Service
	analyticsStore     rest.AnalyticsStore
	clickHouseExporter *clickhouse.Exporter
	usage              *usageRuntime
	logDrainAllow      *httputil.PrivateAllowlist
	values             *bigvalue.Values
}

type pgxPoolStatter struct {
	pool *pgxpool.Pool
}

var _ rest.PoolBackpressureSnapshotter = pgxPoolStatter{}

func poolStatterFromPgxPool(dbPool *pgxpool.Pool) rest.PoolStatter {
	if dbPool == nil {
		return nil
	}
	return pgxPoolStatter{pool: dbPool}
}

func (s pgxPoolStatter) AcquiredConns() int32 {
	return s.BackpressureStats().AcquiredConns
}

func (s pgxPoolStatter) MaxConns() int32 {
	return s.BackpressureStats().MaxConns
}

func (s pgxPoolStatter) EmptyAcquireCount() int64 {
	return s.BackpressureStats().EmptyAcquireCount
}

func (s pgxPoolStatter) EmptyAcquireWaitTime() time.Duration {
	return s.BackpressureStats().EmptyAcquireWaitTime
}

func (s pgxPoolStatter) BackpressureStats() rest.PoolBackpressureStats {
	stat := s.pool.Stat()
	return rest.PoolBackpressureStats{
		AcquiredConns:        stat.AcquiredConns(),
		TotalConns:           stat.TotalConns(),
		MaxConns:             stat.MaxConns(),
		EmptyAcquireCount:    stat.EmptyAcquireCount(),
		EmptyAcquireWaitTime: stat.EmptyAcquireWaitTime(),
	}
}

// startAPIServer starts the HTTP API server and its graceful shutdown goroutine.
//
//nolint:maintidx // wires every server dependency once, then its shutdown, in order
func startAPIServer(deps apiServerDeps) error {
	g := deps.group
	cfg := deps.config
	queries := deps.queries

	costService := usage.NewCostService(usage.NewCostPGStore(deps.analyticsDB))

	apiStats, triggerStats, analyticsStats := deps.pools.requestPoolStats()
	if deps.analyticsStore != nil {
		// ClickHouse answers these requests, so the size of the Postgres pool says nothing
		// about them.
		analyticsStats = nil
	}

	srv := rest.NewServer(rest.ServerDeps{
		Config:               cfg,
		Store:                queries,
		AnalyticsStore:       deps.analyticsStore,
		Queue:                deps.queue,
		PubSub:               deps.publisher,
		MetricsHandler:       deps.metricsHandler,
		Metrics:              deps.metrics,
		TaskHook:             deps.taskHook,
		HealthRegistry:       deps.healthRegistry,
		PipelineCallback:     deps.stepCallback,
		PipelineEngine:       deps.pipelineEngine,
		TxPool:               deps.txPool,
		Values:               deps.values,
		PoolStatter:          apiStats,
		TriggerPoolStatter:   triggerStats,
		AnalyticsPoolStatter: analyticsStats,
		AnalyticsDB:          deps.analyticsDB,
		RedisClient:          deps.redisClient,
		CacheBus:             deps.cacheBus,
		CacheRegistry:        deps.cacheRegistry,
		Encryptor:            deps.encryptor,
		UsageReader:          usageReader(deps.usage),
		ResourceLimit:        usageResourceLimit(deps.usage),
		RetentionLimit:       usageRetentionLimit(deps.usage),
		RunAdmission:         usageRunAdmission(deps.usage),
		ProjectLimit:         usageProjectLimit(deps.usage),
		PriorityLimit:        usagePriorityLimit(deps.usage),
		CostService:          nilSafeCostService(costService),
		BudgetService:        budgetServiceFor(cfg, queries),
		AnomalyService:       newAnomalyAPI(deps.analyticsDB, deps.txPool),
		Approvals:            deps.approvals,
		Workflows:            deps.workflows,
		CHExporter:           deps.clickHouseExporter,
		Version:              version,
		AuditAsyncBufferSize: cfg.AuditAsyncBufferSize,
		LogDrainAllowlist:    deps.logDrainAllow,
	})
	saver, err := newWorkflowSaver(queries, deps.values)
	if err != nil {
		return err
	}
	srv.SetWorkflowStepRoutes(workflows.NewStepRoutes(saver, cfg.JWTSigningKey))
	if err := srv.SetRunControls(rest.RunControlsDeps{
		Store: queries, Queue: deps.queue, Engine: deps.pipelineEngine, Callback: deps.stepCallback,
	}); err != nil {
		return fmt.Errorf("run controls: %w", err)
	}
	registerAPIMetrics(deps.metrics, srv)

	httpServer := &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.Port),
		Handler:           srv,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      90 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	g.Go("api server", func(context.Context) error {
		slog.Info("api server listening", "addr", httpServer.Addr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("http server: %w", err)
		}
		return nil
	})

	g.Go("api shutdown", func(ctx context.Context) error {
		<-ctx.Done()
		slog.Info("shutting down api server")
		return shutdownAPIServer(srv, httpServer, apiShutdownTimeout) //nolint:contextcheck // shutdown runs after ctx is cancelled
	})
	return nil
}

// apiShutdownTimeout bounds how long open requests get to finish.
const apiShutdownTimeout = 10 * time.Second

// apiLifecycle is what shutting down the API server needs of the API handler.
type apiLifecycle interface {
	EndStreams()
	Close()
}

// httpShutdowner is the part of *http.Server that stops intake and waits for
// open requests.
type httpShutdowner interface {
	Shutdown(ctx context.Context) error
}

// shutdownAPIServer stops the API in the order that loses no request's work:
// open streams are ended so they do not hold the HTTP drain, the HTTP server
// stops intake and waits for requests in flight, and only then is the handler
// closed. Closing the handler first would stop the audit drainer, the caches and
// the background pool under requests that are still running.
func shutdownAPIServer(srv apiLifecycle, httpServer httpShutdowner, timeout time.Duration) error {
	srv.EndStreams()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), timeout)
	defer shutdownCancel()
	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		// Requests are still in flight past the drain budget. Closing the handler
		// now would stop the audit drainer, caches and background pool under
		// them, so leave it open and report the timeout to the caller.
		slog.Warn("api shutdown timed out with requests still in flight; handler left open", "error", err)
		return err
	}
	srv.Close()
	return nil
}

// buildAuditSIEMDrain returns the forwarder of Record entries to the SIEM
// endpoint, or nil when none is configured.
func buildAuditSIEMDrain(cfg *config.Config, metrics *telemetry.Metrics) *logdrain.AuditSIEMDrain {
	siemDrain := logdrain.NewAuditSIEMDrain(
		cfg.AuditSIEMEndpoint,
		cfg.AuditSIEMAuthToken,
		cfg.AuditSIEMBatchSize,
		cfg.AuditSIEMFlushInterval,
	)
	if siemDrain == nil {
		return nil
	}
	slog.Info("audit SIEM drain enabled",
		"endpoint", httputil.RedactURLForLog(cfg.AuditSIEMEndpoint),
		"batch_size", cfg.AuditSIEMBatchSize,
		"flush_interval", cfg.AuditSIEMFlushInterval)
	if metrics == nil {
		return siemDrain
	}
	siemDrain.SetDroppedCounter(metrics.AuditSIEMDropped)
	siemDrain.SetMetrics(
		metrics.AuditSIEMForwarded,
		metrics.AuditSIEMFailed,
		metrics.AuditSIEMCircuitOpen,
		metrics.AuditSIEMBatchSize,
	)
	if err := metrics.ObserveSIEMBreakerState(otel.Meter("strait"), siemDrain); err != nil {
		slog.Warn("failed to register SIEM breaker state metrics callback", "error", err)
	}
	return siemDrain
}

// stopAuditSIEMDrain sends what is buffered and stops the drain. The explicit
// flush matters: Stop waits less than one flush interval.
func stopAuditSIEMDrain(ctx context.Context, siemDrain *logdrain.AuditSIEMDrain) {
	flushCtx, flushCancel := context.WithTimeout(ctx, 5*time.Second)
	defer flushCancel()
	if err := siemDrain.FlushNow(flushCtx); err != nil {
		slog.Warn("audit SIEM drain final flush failed", "error", err)
	}
	stopCtx, stopCancel := context.WithTimeout(ctx, 5*time.Second)
	defer stopCancel()
	siemDrain.Stop(stopCtx)
}

func registerAPIMetrics(metrics *telemetry.Metrics, srv *rest.Server) {
	if metrics == nil {
		return
	}
	if err := metrics.ObserveAuditDrainer(otel.Meter("strait"), srv); err != nil {
		slog.Warn("failed to register audit drainer metrics callback", "error", err)
	}
}

func startProfilingServer(g *serviceGroup, cfg *config.Config, rdb *redis.Client, metrics *telemetry.Metrics, version string) {
	if !profilingManagementListenerEnabled(cfg) {
		return
	}

	handler := rest.NewProfilingHandler(rest.ProfilingHandlerDeps{
		Config:      cfg,
		RedisClient: rdb,
		Metrics:     metrics,
		Version:     version,
	})
	httpServer := &http.Server{
		Addr:              profilingManagementAddr(cfg),
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      90 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	g.Go("profiling server", func(context.Context) error {
		slog.Info("profiling management server listening", "addr", httpServer.Addr)
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			return fmt.Errorf("profiling management server: %w", err)
		}
		return nil
	})

	g.Go("profiling shutdown", func(ctx context.Context) error {
		<-ctx.Done()
		slog.Info("shutting down profiling management server")
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		return httpServer.Shutdown(shutdownCtx) //nolint:contextcheck // shutdown runs after ctx is cancelled
	})
}

func profilingManagementListenerEnabled(cfg *config.Config) bool {
	return cfg != nil && cfg.ProfilingEnabled && cfg.ProfilingManagementEnabled
}

func profilingAPIListenerEnabled(cfg *config.Config) bool {
	if cfg == nil || !cfg.ProfilingEnabled {
		return false
	}
	if cfg.ProfilingManagementEnabled && !cfg.ProfilingAPIEnabled {
		return false
	}
	return cfg.ProfilingAPIEnabled || !cfg.ProfilingManagementEnabled
}

func profilingManagementAddr(cfg *config.Config) string {
	return net.JoinHostPort(cfg.ProfilingManagementBindAddr, strconv.Itoa(cfg.ProfilingManagementPort))
}

// startGRPCServer starts the gRPC server for the Worker streaming API. On SIGTERM
// it tells connected workers to leave, so they reconnect to other replicas.
func startGRPCServer(g *serviceGroup, cfg *config.Config, queries *store.Queries, pub pubsub.Publisher, rdb *redis.Client, q queue.Queue, version string, decryptor workers.SecretDecryptor, values *bigvalue.Values, extra ...workers.ServerOption) (*workers.Server, error) {
	if !cfg.GRPCEnabled {
		return nil, nil //nolint:nilnil // no server and no error means the worker plane is off
	}
	if pub == nil {
		// Refuse to boot rather than serve a worker stream that will panic
		// the first time a worker connects (subscribe / publish on a nil
		// publisher). Operators see a clear cause instead of a recovered
		// internal error after the fact.
		return nil, errors.New("grpc worker plane is enabled but no pubsub publisher is configured: set REDIS_URL or disable GRPC_ENABLED")
	}
	if err := waitForPubsubReady(context.Background(), pub, cfg.GRPCPubsubStartupTimeout); err != nil {
		slog.Error("service.startup.gate", "component", "pubsub", "result", "timeout", "error", err)
		return nil, err
	}
	slog.Info("service.startup.gate", "component", "pubsub", "result", "ok")

	saver, err := newWorkflowSaver(queries, values)
	if err != nil {
		return nil, err
	}
	opts := []workers.ServerOption{
		workers.WithAuthLimiter(ratelimit.NewAuthLimiter(rdb, true)),
		workers.WithAPIKeyCache(rdb, cfg.APIKeyCacheTTL),
		workers.WithVersion(version),
		workers.WithSecretDecryptor(decryptor),
		workers.WithStepSaver(saver),
	}
	if readyRunQueue, ok := q.(workers.ReadyRunEnqueuer); ok {
		opts = append(opts, workers.WithReadyRunEnqueuer(readyRunQueue))
	}
	opts = append(opts, extra...)
	srv, err := workers.NewServer(cfg, queries, pub, opts...)
	if err != nil {
		return nil, fmt.Errorf("grpc server: %w", err)
	}
	// Serve also runs the sweeps and syncs of connected workers.
	goPlatform(g, "grpc server", store.PlatformWorkerStream, func(ctx context.Context) error {
		if err := srv.Serve(ctx); err != nil {
			return fmt.Errorf("grpc server: %w", err)
		}
		return nil
	})
	return srv, nil
}

type pubsubPinger interface {
	Ping(ctx context.Context) error
}

// defaultPubsubReadyBudget bounds the wait for pubsub when the caller sets none.
const defaultPubsubReadyBudget = 30 * time.Second

func waitForPubsubReady(ctx context.Context, pub pubsub.Publisher, budget time.Duration) error {
	pinger, ok := pub.(pubsubPinger)
	if !ok {
		return errors.New("grpc worker plane pubsub publisher does not support readiness ping")
	}
	if budget <= 0 {
		budget = defaultPubsubReadyBudget
	}
	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()
	backoffs := []time.Duration{100 * time.Millisecond, 250 * time.Millisecond, 500 * time.Millisecond, time.Second}
	attempt := 0
	for {
		if err := pinger.Ping(ctx); err == nil {
			return nil
		}
		delay := backoffs[min(attempt, len(backoffs)-1)]
		attempt++
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return fmt.Errorf("grpc worker plane pubsub readiness timeout after %s: %w", budget, ctx.Err())
		case <-timer.C:
		}
	}
}

// workerRuntimeDeps is what a worker runs on. The database fields are the
// background path; the executor runs on dispatch, and what is due at a time on timer.
type workerRuntimeDeps struct {
	group              *serviceGroup
	config             *config.Config
	queries            *store.Queries
	txPool             store.TxBeginner
	db                 *store.ScopedPool
	analyticsDB        *store.ScopedPool
	dispatch           pathRuntime
	timer              pathRuntime
	queue              scheduler.CronQueue
	backpressure       *queue.Backpressure
	publisher          pubsub.Publisher
	cacheRegistry      *straitcache.Registry
	cacheBus           *straitcache.Bus
	redisClient        *redis.Client
	metrics            *telemetry.Metrics
	stepCallback       *pipelines.StepCallback
	pipelineEngine     *pipelines.PipelineEngine
	healthRegistry     *health.Registry
	clickHouseExporter *clickhouse.Exporter
	workerPlane        *workers.Server
	encryptor          rest.Encryptor
	usage              *usageRuntime
	values             bigValues
	// lateResults is set by the executor and used by the scheduler.
	lateResults *lateResultFinalizer
	// sloEvaluator is shared by the scheduler, which runs it, and the outbox
	// relay, which wakes it.
	sloEvaluator *scheduler.SLOEvaluator
	// auditDrain receives new Record entries from the outbox relay. It is nil
	// when no SIEM endpoint is configured.
	auditDrain *logdrain.AuditSIEMDrain
}

func newCacheBus(pub pubsub.Publisher) (*straitcache.Registry, *straitcache.Bus) {
	registry := straitcache.NewRegistry(straitcache.RegistryConfig{})
	return registry, straitcache.NewBus(pub, straitcache.BusConfig{Origin: registry.Origin()})
}

// startCacheBus applies the invalidations of other processes to registry.
func startCacheBus(g *serviceGroup, registry *straitcache.Registry, bus *straitcache.Bus) {
	g.Go("cache bus", func(ctx context.Context) error {
		return bus.Run(ctx, registry)
	})
	slog.Info("cachebus subscriber enabled",
		"channel", bus.Channel(),
		"origin", registry.Origin(),
	)
}

// startScheduler starts the scheduler and every loop that has one owner.
func startScheduler(deps workerRuntimeDeps) {
	goPlatform(deps.group, "scheduler", store.PlatformScheduler, func(ctx context.Context) error {
		return runWorkerScheduler(ctx, deps)
	})
}

// observeExecutor registers the health checks and backlog metrics of a process
// that runs an executor. Neither check decides readiness.
func observeExecutor(deps workerRuntimeDeps, p *worker.Pool) {
	registerWorkerHealthChecks(deps.healthRegistry, p, deps.dispatch.queries, deps.config.WorkerConcurrency)
	registerWorkerMetrics(deps.group, deps.metrics, deps.queries, deps.clickHouseExporter)
}

// startExecutor starts the executor, its pool, and the drain that stops them,
// and returns the pool.
//
//nolint:maintidx // the start order of one executor and the drain that stops it
func startExecutor(deps workerRuntimeDeps) *worker.Pool {
	g := deps.group
	cfg := deps.config
	metrics := deps.metrics
	workerPlane := deps.workerPlane

	poolOpts := []worker.PoolOption{worker.WithWorkerCalls(worker.MaxWorkerCalls)}
	if cfg.WorkerQueueSize > 0 {
		poolOpts = append(poolOpts, worker.WithQueueSize(cfg.WorkerQueueSize))
	}

	adaptive := worker.NewAdaptiveConcurrency(cfg.AdaptiveConcurrencyMin, cfg.AdaptiveConcurrencyMax, cfg.WorkerConcurrency)
	poolConcurrency := max(adaptive.CurrentLimit(), cfg.AdaptiveConcurrencyMax)
	slog.Info(
		"adaptive worker concurrency enabled",
		"min", cfg.AdaptiveConcurrencyMin,
		"max", cfg.AdaptiveConcurrencyMax,
		"initial", adaptive.CurrentLimit(),
	)

	p := worker.NewPool(poolConcurrency, poolOpts...)
	notifier := queue.NewQueueNotifier(sessionURL(cfg), slog.Default())
	wakeCh := notifier.Wake()
	g.Go("queue wakes", func(ctx context.Context) error {
		notifier.Run(ctx)
		return nil
	})
	slog.Info("worker queue listen/notify enabled", "channel", queue.QueueWakeChannel)

	execCfg := buildExecutorConfig(deps, p, wakeCh, notifier, adaptive)
	stopGateways := applyWorkersToExecutorConfig(&execCfg, deps)

	exec := worker.NewExecutor(execCfg)
	setWorkflowEngine(exec, cfg, deps.dispatch.queries, workflowWorkersOf(execCfg.WorkerDispatcher),
		workflows.NewLimitsCache(workflows.StoreRunLimits(deps.dispatch.queries)))
	if workerPlane != nil {
		workerPlane.SetRunResultFinalizer(exec)
	}
	deps.lateResults.set(exec)

	registerWorkerSubscribers(exec, metrics)
	registerPoolMetrics(metrics, p)

	goPlatform(g, "adaptive concurrency", store.PlatformExecutor, func(ctx context.Context) error {
		if adaptive != nil {
			pressure := newWorkerPressure(deps.dispatch.pool, cfg)
			adaptive.Run(ctx, 3*time.Second, func(probeCtx context.Context) (int, float64, bool, error) {
				queued, err := deps.dispatch.queries.QueuedRunsUpTo(probeCtx, int64(adaptive.DepthOfInterest()))
				if err != nil {
					return 0, 0, false, err
				}
				//nolint:contextcheck // a gauge read has no request context
				return int(queued), adaptive.PeakUtilization(p.ActiveCount()), pressure.high(), nil
			}, slog.Default())
		}
		return nil
	})

	goPlatform(g, "executor", store.PlatformExecutor, func(ctx context.Context) error {
		exec.Run(ctx)
		return nil
	})

	goPlatform(g, "executor drain", store.PlatformExecutor, func(ctx context.Context) error {
		defer stopGateways()
		<-ctx.Done()
		shutdownStartedAt := time.Now()
		inFlightRuns := p.RunningWorkers()
		runCompletedBefore := p.CompletedTasks()
		logWorkerShutdownStart(slog.Default(), shutdownStartedAt, inFlightRuns, cfg.WorkerDrainTimeout)
		drainCtx, drainCancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.WorkerDrainTimeout)
		defer drainCancel()
		poolErr, err := exec.Drain(drainCtx)
		runCompletedAfter := p.CompletedTasks()
		runsDrainedU64 := uint64(0)
		if runCompletedAfter >= runCompletedBefore {
			runsDrainedU64 = runCompletedAfter - runCompletedBefore
		}
		runsDrained := int64(min(runsDrainedU64, uint64(math.MaxInt64)))
		logWorkerShutdownComplete(slog.Default(), metrics, time.Now(), runsDrained, shutdownReason(poolErr), poolErr) //nolint:contextcheck // logged after ctx is cancelled
		// Runs still in flight at the deadline are left to lease recovery, which is not a
		// service failure.
		if poolErr != nil {
			return nil
		}
		return err
	})
	return p
}

func runWorkerScheduler(ctx context.Context, deps workerRuntimeDeps) error {
	cfg := deps.config
	queries := deps.queries

	schedOpts := baseSchedulerOptions(deps)
	schedOpts = appendPartitionReclaimer(schedOpts, cfg, queries)
	schedOpts = appendAnomalySchedulerOptions(schedOpts, deps)
	schedOpts = appendBackpressureSampler(schedOpts, deps)
	if deps.encryptor != nil {
		schedOpts = append(schedOpts, scheduler.WithRotationSecretDecryptor(deps.encryptor))
	}
	schedOpts = append(schedOpts, scheduler.WithSentryRuntime(cfg.Mode, cfg.DefaultRegion, version))
	purger, closePurger, err := newProjectPurger(ctx, cfg, queries)
	if err != nil {
		return err
	}
	// Deferred past sched.Stop, so a purge in flight keeps its connection.
	defer closePurger()
	approvalTimers, err := newApprovals(deps.timer.queries, deps.timer.stepCallback, false)
	if err != nil {
		return err
	}
	scheduled, err := newWorkflows(deps.timer.queries, cfg, deps.timer.queue)
	if err != nil {
		return err
	}
	schedOpts = append(schedOpts,
		scheduler.WithJobs(newRetention(deps, purger).Jobs()...),
		scheduler.WithTimers(pipelines.NewTimerDriver(deps.timer.queries, deps.timer.stepCallback, sessionURL(cfg), slog.Default(), approvalTimers,
			workflows.NewWaitTimers(deps.timer.queries, eventfilter.Eval, slog.Default()).
				AdmitChildren(runs.Admission{Store: deps.timer.queries}.AdmitChild(runs.TxProjectQuotas)).
				CountChildren(usageChildMeter(deps.usage)),
			workflows.NewChildCancels(deps.timer.queries, slog.Default())).
			OnWaitEnded(func(ctx context.Context, trigger *domain.EventTrigger) {
				rest.PublishTriggerStatusChange(ctx, deps.publisher, trigger)
			})),
		scheduler.WithDueRunLeader(sessionURL(cfg)),
		scheduler.WithWorkflowLeases(workflows.NewLeaseSweep(queries)),
		scheduler.WithWorkflowHealth(queries),
		scheduler.WithTimerPath(scheduler.TimerPath{
			Store: deps.timer.queries, Queue: deps.timer.queue, PipelineTrigger: deps.timer.engine,
			PipelineCallback: deps.timer.stepCallback, WorkflowTrigger: scheduledWorkflows{service: scheduled},
		}))

	sched := scheduler.New(ctx, cfg, queries, deps.queue, deps.stepCallback, deps.pipelineEngine, schedOpts...)
	if err := sched.Start(ctx); err != nil {
		return fmt.Errorf("start scheduler: %w", err)
	}
	<-ctx.Done()
	slog.Info("shutting down scheduler")
	sched.Stop() //nolint:contextcheck // shutdown runs after ctx is cancelled
	return nil
}

// newWorkflowSaver builds the saver of workflow steps, which evaluates the filters of event waits as the timers
// of waits and the delivery of events do, and reads the input of an invoke sent by reference from values, to hold
// it to the child's input schema. Nil values read nothing. The limits of a run come from the settings of its project.
func newWorkflowSaver(queries *store.Queries, values *bigvalue.Values) (*workflows.Saver, error) {
	saver := workflows.NewSaver(queries)
	saver.SetEventFilter(eventfilter.Eval)
	if err := saver.SetLimits(workflows.NewLimitsCache(workflows.StoreRunLimits(queries))); err != nil {
		return nil, fmt.Errorf("workflow step saver: %w", err)
	}
	if values.Configured() {
		saver.SetValueLoader(func(ctx context.Context, projectID, runID string, ref domain.ValueRef) ([]byte, error) {
			return values.Load(ctx, bigvalue.Run(projectID, runID), ref)
		})
	}
	return saver, nil
}

// newWorkflows builds the code-first workflows service on queries. An endpoint address passes the outbound guard of the deployment at registration, as at every call, and must be https
// when ENDPOINT_REQUIRE_TLS is on. A new run, from a trigger, is counted once on the usage meter and gets its ready event in the transaction that creates
// it (runs).
func newWorkflows(queries *store.Queries, cfg *config.Config, runQueue *queue.PgQueQueue) (*workflows.Service, error) {
	created := func(ctx context.Context, tx store.DBTX, run *domain.WorkflowRun) error {
		return runQueue.WorkflowRunCreatedInTx(ctx, tx, queue.WorkflowRunReady{
			RunID: run.ID, ProjectID: run.ProjectID, Priority: run.Priority, Mode: run.DispatchMode,
		})
	}
	service, err := workflows.New(workflows.Config{
		Store:      queries,
		CheckURL:   httputil.AllowPrivate(cfg.AllowPrivateEndpoints).WithRequireTLS(cfg.EndpointRequireTLS).Validate,
		RunCreated: created,
		// The describe call of a sync dials through the same guard as every call of a run.
		AllowPrivateEndpoints: cfg.AllowPrivateEndpoints,
	})
	if err != nil {
		return nil, fmt.Errorf("workflows: %w", err)
	}
	return service, nil
}

// newApprovals builds the approvals module on queries. An answer and an expiry move the
// pipeline runs of callback on, in their own transaction. inRequest says the calls come
// inside the transaction of a request, which a refusal rolls back.
func newApprovals(queries *store.Queries, callback *pipelines.StepCallback, inRequest bool) (*approvals.Service, error) {
	service, err := approvals.New(approvals.Config{
		Permission: domain.PermissionApprovalsDecide,
		Reads:      queries,
		Runs:       callback.ApprovalRuns(),
		Channels:   approvals.BuiltInChannels(),

		CallerRecordsRefusals: inRequest,
	})
	if err != nil {
		return nil, fmt.Errorf("approvals: %w", err)
	}
	return service, nil
}

// newRetention builds the background deletes of the scheduler.
func newRetention(deps workerRuntimeDeps, purger scheduler.ProjectPurger) *scheduler.Retention {
	var alerts scheduler.ProjectDeleteNotifier
	if endpoint := deps.config.OperatorAlertWebhookURL; endpoint != "" {
		alerts = logdrain.NewOperatorWebhook(endpoint)
	}
	return scheduler.NewRetention(scheduler.RetentionConfig{
		Alerts:          alerts,
		Store:           deps.queries,
		Projects:        purger,
		Connections:     projects.NewConnections(deps.queries),
		RunDaysLimit:    usageRunDaysLimit(deps.usage),
		PipelineDefault: deps.config.PipelineRetention,
		Records: record.NewRetention(
			deps.queries, deps.queries, deps.config.AuditRetentionDefaultDays),
		RecordsInterval: deps.config.ReaperInterval,
		Locker:          deps.queries,
		Metrics:         deps.metrics,
		Logger:          slog.Default(),
	})
}

// newDeadLetterCap builds the cap every path that dead-letters a run applies.
func newDeadLetterCap(cfg *config.Config, queries *store.Queries) *deadletter.Cap {
	return deadletter.NewCap(queries, cfg.DeadLetterLimits(), slog.Default())
}

func baseSchedulerOptions(deps workerRuntimeDeps) []scheduler.SchedulerOption {
	queries := deps.queries
	db := deps.db
	jobs := []scheduler.Job{
		scheduler.NewPriorityPromoter(db, scheduler.PriorityPromoterConfig{
			Interval:     60 * time.Second,
			AgeThreshold: 5 * time.Minute,
			MaxPriority:  1000,
			BatchLimit:   500,
			Logger:       slog.Default(),
		}).WithAdvisoryLocker(queries).Job(),
		scheduler.NewPartitionEnsurer(queries, scheduler.PartitionEnsurerConfig{
			Interval:    24 * time.Hour,
			MonthsAhead: 2,
			Logger:      slog.Default(),
		}).WithAdvisoryLocker(queries).WithWorkflowJournal(queries).Job(),
		scheduler.NewDLQAgeOut(queries, scheduler.DLQAgeOutConfig{
			Interval:   24 * time.Hour,
			Retention:  30 * 24 * time.Hour,
			BatchLimit: 1000,
			Logger:     slog.Default(),
		}).WithAdvisoryLocker(queries).Job(),
		scheduler.NewDependencyRelease(queries, scheduler.DependencyReleaseConfig{
			Logger: slog.Default(),
		}).WithAdvisoryLocker(queries).Job(),
		scheduler.NewPlanDriftMonitor(queries, scheduler.PlanDriftMonitorConfig{
			Queries:  scheduler.DefaultWatchedQueries(),
			Interval: 24 * time.Hour,
			Logger:   slog.Default(),
		}).WithAdvisoryLocker(queries).Job(),
		scheduler.CanaryJob(pipelines.NewCanaryEvaluator(queries, slog.Default())),
		newLateResultsJob(deps),
		bigValueSweepJob(deps.values.background, queries),
	}
	if repairer, ok := deps.queue.(scheduler.ReadyRunRepairer); ok {
		jobs = append(jobs,
			scheduler.NewReadyRunReconciler(repairer, scheduler.DefaultReadyRunReconcileInterval, 1000).Job())
	}
	return []scheduler.SchedulerOption{
		scheduler.WithSchedulerMetrics(deps.metrics),
		scheduler.WithSLOEvaluator(deps.sloEvaluator),
		scheduler.WithDeadLetterCap(newDeadLetterCap(deps.config, queries)),
		scheduler.WithJobs(jobs...),
	}
}

func appendPartitionReclaimer(
	opts []scheduler.SchedulerOption,
	cfg *config.Config,
	queries *store.Queries,
) []scheduler.SchedulerOption {
	if !cfg.TerminalArchiveEnabled || !cfg.PartitionReclaimEnabled {
		return opts
	}
	reclaimer := scheduler.NewPartitionReclaimer(queries, scheduler.PartitionReclaimerConfig{
		Interval:     cfg.PartitionReclaimInterval,
		SafetyMonths: cfg.PartitionReclaimSafety,
		Logger:       slog.Default(),
	}).WithAdvisoryLocker(queries)
	opts = append(opts, scheduler.WithJobs(reclaimer.Job()))
	slog.Info("partition reclaimer enabled",
		"interval", cfg.PartitionReclaimInterval,
		"safety_months", cfg.PartitionReclaimSafety,
	)
	return opts
}

func appendBackpressureSampler(opts []scheduler.SchedulerOption, deps workerRuntimeDeps) []scheduler.SchedulerOption {
	cfg := deps.config
	if cfg.BackpressureSamplerInterval <= 0 {
		return opts
	}
	qm, err := queue.Metrics()
	if err != nil || qm == nil {
		slog.Warn("backpressure sampler disabled: queue metrics unavailable", "err", err)
		return opts
	}
	if deps.backpressure == nil {
		slog.Warn("backpressure sampler disabled: controller unavailable")
		return opts
	}
	sampler := scheduler.NewBackpressureSampler(
		deps.backpressure,
		qm,
		cfg.BackpressureSamplerInterval,
	)
	if sampler == nil {
		return opts
	}
	opts = append(opts, scheduler.WithJobs(sampler.Job()))
	slog.Info("backpressure sampler enabled", "interval", cfg.BackpressureSamplerInterval)
	return opts
}

// claimTimeout is above the statement timeout of the database, so the server ends a slow claim statement
// first and rolls it back. Zero, for a database without one, leaves the default of the executor.
func claimTimeout(statement time.Duration) time.Duration {
	if statement <= 0 {
		return 0
	}
	return statement + 5*time.Second
}

//nolint:maintidx // wires every executor field once, in one flat list
func buildExecutorConfig(
	deps workerRuntimeDeps,
	p *worker.Pool,
	wakeCh <-chan struct{},
	notifier queue.DegradedNotifier,
	adaptive *worker.AdaptiveConcurrency,
) worker.ExecutorConfig {
	cfg := deps.config
	partitions := append([]string(nil), cfg.WorkerPartitions...)
	partitionWeights := cfg.WorkerPartitionWeights
	if len(partitions) > 0 {
		slog.Info("worker queue partitioning enabled", "partitions", partitions)
	}

	execCfg := worker.ExecutorConfig{
		Pool:                    p,
		Queue:                   deps.dispatch.queue,
		Wake:                    wakeCh,
		Degraded:                notifier,
		ConcurrencyLimit:        adaptive,
		Store:                   deps.dispatch.queries,
		TxPool:                  deps.dispatch.db,
		CompletionWindow:        cfg.WorkerCompletionWindow,
		PollInterval:            cfg.PollerInterval,
		WakePollGap:             cfg.QueueWakePollGap,
		WakePollGapMax:          cfg.QueueWakePollGapMax,
		HeartbeatInterval:       cfg.HeartbeatInterval,
		Metrics:                 deps.metrics,
		PipelineCallback:        deps.dispatch.stepCallback,
		Values:                  deps.values.dispatch,
		Partitions:              partitions,
		PartitionWeights:        partitionWeights,
		ExecutorHTTPTimeout:     cfg.ExecutorHTTPTimeout,
		ClaimTimeout:            claimTimeout(cfg.DBStatementTimeout),
		ExecutorIdleConnTimeout: cfg.ExecutorIdleConnTimeout,
		ExecutionTraceMode:      cfg.ExecutionTraceMode,
		AdaptiveTimeoutEnabled:  cfg.AdaptiveTimeoutEnabled,
		AllowPrivateEndpoints:   cfg.AllowPrivateEndpoints,
		EndpointRequireTLS:      cfg.EndpointRequireTLS,
		WebhookMaxAttempts:      cfg.WebhookMaxAttempts,
		JobCacheTTL:             cfg.JobCacheTTL,
		VersionCacheTTL:         cfg.VersionCacheTTL,
		RunVersionCacheTTL:      cfg.RunVersionCacheTTL,
		JobHealthCacheTTL:       cfg.JobHealthCacheTTL,
		EndpointGuardCacheTTL:   cfg.EndpointGuardCacheTTL,

		EndpointHealthSuccessSampleInterval:  cfg.EndpointHealthSuccessSampleInterval,
		EndpointCircuitSuccessSampleInterval: cfg.EndpointCircuitSuccessSampleInterval,

		RedisClient:              deps.redisClient,
		CacheRegistry:            deps.cacheRegistry,
		CacheBus:                 deps.cacheBus,
		MaxDequeueBatchSize:      cfg.MaxDequeueBatchSize,
		DefaultJobMaxConcurrency: cfg.DefaultJobMaxConcurrency,
		MaxSnoozeCount:           cfg.MaxSnoozeCount,
		JWTSigningKey:            cfg.JWTSigningKey,
		ExternalAPIURL:           cfg.ExternalAPIURL,
		DefaultRegion:            cfg.DefaultRegion,
		Mode:                     cfg.Mode,
		Version:                  version,
		EventChannelSize:         cfg.WorkerEventChannelSize,
		SecretDecryptor:          deps.encryptor,
		DeadLetterCap:            newDeadLetterCap(cfg, deps.dispatch.queries),
	}
	applyUsageToExecutorConfig(&execCfg, deps)
	return execCfg
}

// registerWorkerSubscribers registers what the executor does with its own
// lifecycle events: traces and metrics. Live updates and analytics come from the
// event outbox relay.
func registerWorkerSubscribers(exec *worker.Executor, metrics *telemetry.Metrics) {
	exec.Use(worker.TracingMiddleware())
	if metrics != nil {
		exec.Subscribe(worker.MetricsSubscriber(metrics))
	}
}

func registerWorkerHealthChecks(
	healthReg *health.Registry,
	p *worker.Pool,
	queries *store.Queries,
	workerConcurrency int,
) {
	healthReg.Register(health.NewPoolChecker(p))

	queueDepthThreshold := int64(max(workerConcurrency*100, 1000))
	healthReg.Register(health.NewQueueDepthChecker(func(checkCtx context.Context) (int64, error) {
		return queries.QueuedRunsUpTo(store.PlatformContext(checkCtx, store.PlatformMonitoring), queueDepthThreshold+1)
	}, queueDepthThreshold))
}

func registerPoolMetrics(metrics *telemetry.Metrics, p *worker.Pool) {
	if metrics == nil {
		return
	}
	if err := metrics.ObservePool(otel.Meter("strait"), p); err != nil {
		slog.Warn("failed to register pool metrics callback", "error", err)
	}
}

// registerWorkerMetrics records what a process with an executor measures about the whole
// queue and delivery backlog.
func registerWorkerMetrics(
	g *serviceGroup,
	metrics *telemetry.Metrics,
	queries *store.Queries,
	chExporter *clickhouse.Exporter,
) {
	if metrics == nil {
		return
	}

	meter := otel.Meter("strait")
	if _, err := meter.RegisterCallback(func(callbackCtx context.Context, observer metric.Observer) error {
		stats, err := queries.QueueStats(store.PlatformContext(callbackCtx, store.PlatformMonitoring))
		if err != nil {
			return fmt.Errorf("load queue stats for queue depth metrics: %w", err)
		}
		observer.ObserveInt64(metrics.QueueDepth, int64(stats.Queued), metric.WithAttributes(attribute.String("status", "queued")))
		observer.ObserveInt64(metrics.QueueDepth, int64(stats.Running), metric.WithAttributes(attribute.String("status", "running")))
		observer.ObserveInt64(metrics.QueueDepth, int64(stats.Scheduled), metric.WithAttributes(attribute.String("status", "scheduled")))
		return nil
	}, metrics.QueueDepth); err != nil {
		slog.Warn("failed to register queue depth metrics callback", "error", err)
	}

	goPlatform(g, "worker backlog metrics", store.PlatformMonitoring, func(ctx context.Context) error {
		recordWorkerBacklogMetrics(ctx, metrics, queries, chExporter)
		return nil
	})
}

func recordWorkerBacklogMetrics(
	ctx context.Context,
	metrics *telemetry.Metrics,
	queries *store.Queries,
	chExporter *clickhouse.Exporter,
) {
	ticker := time.NewTicker(samplerInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			telemetry.RunRecovered("worker backlog metrics", func() {
				if chExporter != nil {
					metrics.ClickHouseExporterPending.Record(ctx, int64(chExporter.PendingCount()))
				}
				count, err := queries.CountPendingWebhookDeliveries(ctx)
				if err == nil {
					metrics.WebhookBacklogDepth.Record(ctx, count)
				}
				recordDeliveryLag(ctx, metrics, queries)
			})
		}
	}
}

var deliveryLagScope = store.NewSystemScope("delivery-lag")

// recordDeliveryLag reports every sink, so that one that has caught up reads 0.
func recordDeliveryLag(ctx context.Context, metrics *telemetry.Metrics, queries *store.Queries) {
	lag, err := queries.ReadDeliveryLag(ctx, deliveryLagScope)
	if err != nil {
		if ctx.Err() == nil {
			slog.Warn("read how late deliveries are", "error", err)
		}
		return
	}
	for sink, late := range map[string]time.Duration{
		"webhook": lag.Webhook, "notification": lag.Notification, "log_drain": lag.LogDrain,
	} {
		metrics.DeliveriesOldestDue.Record(ctx, late.Seconds(), metric.WithAttributes(attribute.String("sink", sink)))
	}
	metrics.DeliveriesPaused.Record(ctx, lag.Paused.Seconds())
}

func runMigrations(databaseURL, mode string, lockTimeout time.Duration) error {
	return store.RunMigrations(context.Background(), store.MigrationOptions{
		DatabaseURL: databaseURL,
		Mode:        mode,
		LockTimeout: lockTimeout,
	})
}

// startQueueHealthSampler reads pg_stat_user_tables for the run tables
// every 30s and publishes live/
// dead tuple counts, HOT ratio, and oldest queued age gauges.
func startQueueHealthSampler(g *serviceGroup, db *store.ScopedPool) {
	sampler, err := queue.NewHealthSampler(db, queueHealthInterval, slog.Default())
	if err != nil {
		slog.Warn("failed to create queue health sampler, skipping", "error", err)
		return
	}
	goPlatform(g, "queue health sampler", store.PlatformMonitoring, func(ctx context.Context) error {
		slog.Info("queue health sampler started")
		sampler.Run(ctx)
		return nil
	})
}

// startDBPoolSamplers records the connection statistics of every pool every 15s
// as OTel gauges labeled with the pool's name.
func startDBPoolSamplers(g *serviceGroup, pools *databasePools) {
	for _, opened := range pools.opened {
		sampler, err := telemetry.NewPoolSampler(opened.pool, samplerInterval, slog.Default())
		if err != nil {
			slog.Warn("failed to create db pool sampler, skipping", "pool", opened.class, "error", err)
			continue
		}
		sampler.Named(string(opened.class))
		g.Go("database pool sampler", func(ctx context.Context) error {
			slog.Info("db pool sampler started", "pool", opened.class)
			sampler.Run(ctx)
			return nil
		})
	}
}

// logPostgresSettings logs the server settings that differ from the recommendation in
// internal/pgtuning. It never stops the start: a managed database may not let its operator change
// a setting, and the log is how they learn what it costs.
func logPostgresSettings(ctx context.Context, queries *store.Queries) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	pgtuning.Log(ctx, func(ctx context.Context, names []string) ([]pgtuning.Observed, error) {
		settings, err := queries.PostgresSettings(ctx, names)
		if err != nil {
			return nil, err
		}
		observed := make([]pgtuning.Observed, len(settings))
		for i, s := range settings {
			observed[i] = pgtuning.Observed{Name: s.Name, Setting: s.Setting, Unit: s.Unit, Shown: s.Shown}
		}
		return observed, nil
	}, slog.Default())
}

// startDBWatchdog launches the MVCC-horizon watchdog.
func startDBWatchdog(g *serviceGroup, cfg *config.Config, dbPool *pgxpool.Pool) {
	if !cfg.DBWatchdogEnabled {
		slog.Info("db watchdog disabled via config")
		return
	}
	watchdog, err := telemetry.NewDBWatchdog(dbPool, cfg.DBWatchdogInterval, cfg.DBLongTxnAlertThreshold, slog.Default())
	if err != nil {
		slog.Warn("failed to create db watchdog, skipping", "error", err)
		return
	}
	g.Go("database watchdog", func(ctx context.Context) error {
		slog.Info("db watchdog started",
			"interval", cfg.DBWatchdogInterval,
			"alert_threshold", cfg.DBLongTxnAlertThreshold,
		)
		watchdog.Run(ctx)
		return nil
	})
}

// anomalyMonitorStore composes the Insights store with the notification-channel
// methods on the main queries store, so the scheduler's anomaly monitor
// resolves orgs and cost data (insights) and dispatches notifications (queries)
// through a single dependency.
type anomalyMonitorStore struct {
	*insights.PgStore

	queries *store.Queries
}

func (a *anomalyMonitorStore) ListEnabledNotificationChannels(ctx context.Context, projectID string) ([]domain.NotificationChannel, error) {
	return a.queries.ListEnabledNotificationChannels(ctx, projectID)
}

func (a *anomalyMonitorStore) ListEnabledNotificationChannelsByProjectIDs(ctx context.Context, projectIDs []string) (map[string][]domain.NotificationChannel, error) {
	return a.queries.ListEnabledNotificationChannelsByProjectIDs(ctx, projectIDs)
}

func (a *anomalyMonitorStore) CreateNotificationDelivery(ctx context.Context, d *domain.NotificationDelivery) error {
	return a.queries.CreateNotificationDelivery(ctx, d)
}

// appendAnomalySchedulerOptions registers the monitor of cost and of jobs that
// Insights owns. It runs in every deployment: it reads cost data and run counts.
func appendAnomalySchedulerOptions(opts []scheduler.SchedulerOption, deps workerRuntimeDeps) []scheduler.SchedulerOption {
	anomalyMonitor := scheduler.NewAnomalyMonitor(
		&anomalyMonitorStore{PgStore: insights.NewPgStore(deps.analyticsDB), queries: deps.queries},
		anomalyCheckInterval,
	).WithAdvisoryLocker(deps.queries).WithJobAlerts(deps.queries)
	if deps.redisClient != nil {
		// Share the cooldown through Redis so a restart or a second node does
		// not repeat an alert.
		anomalyMonitor.WithCooldown(scheduler.NewRedisCooldown(goRedisCooldownClient{rdb: deps.redisClient}, 0))
	}
	opts = append(opts, scheduler.WithJobs(anomalyMonitor.Job()))
	slog.Info("anomaly monitor enabled")
	return opts
}

// goRedisCooldownClient adapts a go-redis client to the anomaly cooldown seam.
type goRedisCooldownClient struct {
	rdb *redis.Client
}

func (c goRedisCooldownClient) Get(ctx context.Context, key string) (string, error) {
	val, err := c.rdb.Get(ctx, key).Result()
	if errors.Is(err, redis.Nil) {
		return "", scheduler.ErrCooldownKeyMissing
	}
	return val, err
}

func (c goRedisCooldownClient) Set(ctx context.Context, key string, value any, ttl time.Duration) error {
	return c.rdb.Set(ctx, key, value, ttl).Err()
}

// nilSafeCostService prevents the typed-nil interface trap for the optional
// cost service seam.
func nilSafeCostService(c *usage.CostService) rest.CostService {
	if c == nil {
		return nil
	}
	return c
}

// anomalyAPI reads costs on the analytics pool and writes the settings of an organization on the pool of the API, in the
// transaction of the request, which also has the Record entry of the change.
type anomalyAPI struct {
	*insights.Service

	settings *insights.Service
}

// newAnomalyAPI returns a nil interface without a pool to read costs on.
func newAnomalyAPI(analytics *store.ScopedPool, api store.TxBeginner) rest.AnomalyService {
	if analytics == nil {
		return nil
	}
	reads := insights.NewService(insights.NewPgStore(analytics))
	if pool, ok := api.(store.DBTX); ok {
		if routed, ok := store.RouteByContext(pool).(usage.CostDB); ok {
			return anomalyAPI{Service: reads, settings: insights.NewService(insights.NewPgStore(routed))}
		}
	}
	return reads
}

// SetAnomalyConfig implements rest.AnomalyService.
func (a anomalyAPI) SetAnomalyConfig(ctx context.Context, orgID string, warning, critical float64, minAmountMicroUSD *int64) error {
	return a.settings.SetAnomalyConfig(ctx, orgID, warning, critical, minAmountMicroUSD)
}

// budgetServiceFor returns the cost budgets the API manages, or a nil interface.
func budgetServiceFor(cfg *config.Config, queries *store.Queries) rest.BudgetService {
	if queries == nil {
		return nil
	}
	return usage.NewBudgets(usage.NewPGBudgetStore(queries), slog.Default()).
		WithEstimator(queries).
		WithDeadLetterCap(newDeadLetterCap(cfg, queries))
}

// budgetAdmission adapts the cost budgets to the executor's RunAdmission seam.
// A reservation is settled with the run's cost, so release is nil.
type budgetAdmission struct {
	budgets *usage.Budgets
}

func (b budgetAdmission) AdmitRun(ctx context.Context, job *domain.Job, run *domain.JobRun) (func(), error) {
	if run == nil || run.NoCostBudget {
		// A claim that found no budget of the run's project, organization or job left nothing to
		// read or reserve.
		return nil, nil //nolint:nilnil // nothing was reserved, so there is nothing to release
	}
	claim := usage.RunClaim{RunID: run.ID, Generation: run.ClaimGeneration, State: run.Status}
	switch {
	case run.Kind == domain.RunKindWorkflow:
		// One call of a workflow run, whose definition is its workflow: it has no job, so its project and
		// budget scope come from the run, and it has no job budget.
		claim.ProjectID, claim.WorkflowID = run.ProjectID, run.JobID
	case job != nil:
		claim.ProjectID, claim.JobID = job.ProjectID, job.ID
	default:
		return nil, nil //nolint:nilnil // a job run with no job has no budget to read, so nothing was reserved
	}
	err := b.budgets.Admit(ctx, claim)
	switch {
	case errors.Is(err, usage.ErrBudgetHeld):
		return nil, fmt.Errorf("%w: %w", worker.ErrRunHeld, err)
	case errors.Is(err, usage.ErrBudgetExhausted):
		return nil, fmt.Errorf("%w: %w", worker.ErrRunRefused, err)
	default:
		return nil, err
	}
}

// applyUsageToExecutorConfig wires run cost recording and cost budget admission
// into the executor.
func applyUsageToExecutorConfig(execCfg *worker.ExecutorConfig, deps workerRuntimeDeps) {
	if deps.dispatch.db == nil {
		return
	}
	var rdb redis.Cmdable
	if deps.redisClient != nil {
		rdb = deps.redisClient
	}
	execCfg.RunCostRecorder = usage.NewRunCostRecorder(usage.NewCostPGStore(deps.dispatch.db), rdb, slog.Default())
	var sink usage.ThresholdSink = func(_ context.Context, ev usage.ThresholdEvent) error {
		slog.Info("usage threshold reached",
			"project_id", ev.ProjectID,
			"metric", ev.Metric,
			"percent", ev.Percent,
		)
		return nil
	}
	queries := deps.dispatch.queries
	if queries == nil {
		queries = store.New(deps.dispatch.db)
	} else {
		sink = usage.NewThresholdDeliverySink(queries, slog.Default())
	}
	budgets := usage.NewBudgets(usage.NewPGBudgetStore(queries), slog.Default()).
		WithEstimator(queries).
		WithThresholds(usage.NewThresholdNotifier(rdb, sink, slog.Default()))
	execCfg.RunAdmission = budgetAdmission{budgets: budgets}
}

func usageChildMeter(rt *usageRuntime) store.WorkflowChildMeter {
	if rt == nil {
		return nil
	}
	return queue.UsageChildMeter(rt.svc)
}

// scheduledWorkflows starts the workflow runs of schedules with the trigger that every workflow run goes through.
type scheduledWorkflows struct {
	service *workflows.Service
}

var _ scheduler.WorkflowTrigger = scheduledWorkflows{}

// TriggerScheduledWorkflow implements scheduler.WorkflowTrigger. The scheduler reads the errors of Admit and of the
// store from the chain, so they go back as they came.
func (w scheduledWorkflows) TriggerScheduledWorkflow(ctx context.Context, fire scheduler.WorkflowFire) (*domain.WorkflowRun, error) {
	scope, err := store.NewProjectScope(fire.ProjectID)
	if err != nil {
		return nil, err
	}
	run, _, err := w.service.Trigger(ctx, scope, &workflows.TriggerRequest{
		WorkflowID: fire.WorkflowID, Payload: fire.Payload, IdempotencyKey: fire.Key,
		TriggeredBy: domain.TriggerCron, CreatedBy: fire.CreatedBy, Admit: fire.Admit,
	})
	return run, err
}
