package config

import (
	"fmt"
	"log/slog"
	"net"
	"net/netip"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/cristalhq/aconfig"

	"strait/internal/domain"
)

// minAuditAsyncBuffer is the smallest accepted AUDIT_ASYNC_BUFFER_SIZE.
const minAuditAsyncBuffer = 256

type Config struct {
	// BlobConfig holds the object storage settings; see blob.go.
	BlobConfig

	DatabaseURL string `env:"DATABASE_URL" secret:"true"`
	// DatabaseDirectURL reaches PostgreSQL without a transaction-mode pooler, for
	// migrations and the sessions that listen for wakes: the outbox relay's, the
	// executors', the timer leader's, the due run leader's, and the one each process
	// listens on for new job dependencies. Empty means DatabaseURL is direct.
	DatabaseDirectURL string `env:"DATABASE_DIRECT_URL" secret:"true"`
	// DatabasePlatformURL connects as a role whose sessions have
	// app.platform_scope on, for work that spans projects. Empty means the server
	// connects directly with DatabaseURL's role and sets it as it connects.
	DatabasePlatformURL string `env:"DATABASE_PLATFORM_URL" secret:"true"`
	// DatabasePurgeURL connects as the strait_purge role, the only one that may
	// delete a purged project's Record. Empty means the Record is kept.
	DatabasePurgeURL string `env:"DATABASE_PURGE_URL" secret:"true"`
	// DatabaseAllowInsecureLocal permits sslmode=disable outside development, only
	// for database hosts on this machine or on a compose network.
	DatabaseAllowInsecureLocal bool          `env:"DATABASE_ALLOW_INSECURE_LOCAL" default:"false"`
	RedisURL                   string        `env:"REDIS_URL" secret:"true"`
	RedisSentinelMaster        string        `env:"REDIS_SENTINEL_MASTER"`
	RedisSentinelAddrs         []string      `env:"REDIS_SENTINEL_ADDRS"`
	RedisPoolSize              int           `env:"REDIS_POOL_SIZE" default:"30"`
	RedisMinIdleConns          int           `env:"REDIS_MIN_IDLE_CONNS" default:"5"`
	RedisReadTimeout           time.Duration `env:"REDIS_READ_TIMEOUT" default:"3s"`
	RedisWriteTimeout          time.Duration `env:"REDIS_WRITE_TIMEOUT" default:"3s"`
	RedisConnMaxLifetime       time.Duration `env:"REDIS_CONN_MAX_LIFETIME" default:"30m"`
	RedisCallTimeout           time.Duration `env:"REDIS_CALL_TIMEOUT" default:"50ms"`
	RedisGuardedCallTimeout    time.Duration `env:"REDIS_GUARDED_CALL_TIMEOUT" default:"500ms"`
	RedisBreakerFailures       int           `env:"REDIS_BREAKER_FAILURES" default:"5"`
	RedisBreakerCooldown       time.Duration `env:"REDIS_BREAKER_COOLDOWN" default:"1s"`
	Mode                       string        `env:"MODE" default:"all"`
	Port                       int           `env:"PORT" default:"8080"`
	OpsBindAddr                string        `env:"OPS_BIND_ADDR" default:"0.0.0.0"`
	OpsPort                    int           `env:"OPS_PORT" default:"8081"`
	// WorkerConcurrency is how many runs an executor may have going when it starts, and what it goes
	// back to when idle. The default is AdaptiveConcurrencyMax: the limit grows one step every three
	// seconds, so a lower start makes the first burst wait for it.
	WorkerConcurrency         int           `env:"WORKER_CONCURRENCY" default:"100"`
	InternalSecret            string        `env:"INTERNAL_SECRET" secret:"true"`
	JWTSigningKey             string        `env:"JWT_SIGNING_KEY" secret:"true"`
	SecretEncryptionKey       string        `env:"SECRET_ENCRYPTION_KEY" secret:"true"`
	EncryptionKey             string        `env:"ENCRYPTION_KEY" secret:"true"`
	EncryptionKeyOld          []string      `env:"ENCRYPTION_KEY_OLD" secret:"true"`
	KeyProvider               string        `env:"KEY_PROVIDER" default:"local" secret:"false"`
	KMSRequired               bool          `env:"KMS_REQUIRED" default:"false"`
	KMSKeyID                  string        `env:"KMS_KEY_ID" secret:"false"`
	OIDCEnabled               bool          `env:"OIDC_ENABLED" default:"false"`
	OIDCIssuer                string        `env:"OIDC_ISSUER"`
	OIDCAudience              string        `env:"OIDC_AUDIENCE"`
	OIDCPublicKeyPEM          string        `env:"OIDC_PUBLIC_KEY_PEM" secret:"false"`
	OIDCJWKSURL               string        `env:"OIDC_JWKS_URL"`
	SessionJWKSURL            string        `env:"SESSION_JWKS_URL"`
	SessionIssuer             string        `env:"SESSION_ISSUER"`
	SessionAudience           string        `env:"SESSION_AUDIENCE"`
	LogLevel                  string        `env:"LOG_LEVEL" default:"info"`
	LogFormat                 string        `env:"LOG_FORMAT" default:"json"`
	DeploymentEnvironment     string        `env:"STRAIT_ENV" default:"production"`
	HeartbeatInterval         time.Duration `env:"HEARTBEAT_INTERVAL" default:"5s"`
	ReaperInterval            time.Duration `env:"REAPER_INTERVAL" default:"30s"`
	StaleThreshold            time.Duration `env:"STALE_THRESHOLD" default:"20s"`
	PollerInterval            time.Duration `env:"POLLER_INTERVAL" default:"1s"`
	RunRetentionShort         time.Duration `env:"RUN_RETENTION_SHORT" default:"720h"`
	RunRetentionLong          time.Duration `env:"RUN_RETENTION_LONG" default:"2160h"`
	OTELEndpoint              string        `env:"OTEL_EXPORTER_OTLP_ENDPOINT"`
	OTELTracesSampleRate      float64       `env:"OTEL_TRACES_SAMPLE_RATE" default:"1"`
	WorkflowRunRetentionDays  int           `env:"WORKFLOW_RUN_RETENTION_DAYS" default:"30"`
	EventTriggerRetentionDays int           `env:"EVENT_TRIGGER_RETENTION_DAYS"`
	AuditRetentionDefaultDays int           `env:"AUDIT_RETENTION_DEFAULT_DAYS" default:"365"`
	AuditAsyncBufferSize      int           `env:"AUDIT_ASYNC_BUFFER_SIZE" default:"16384"`
	// OperatorAlertWebhookURL receives alerts meant for whoever runs the server,
	// such as a project delete. Empty sends none; the log and the Record stay.
	OperatorAlertWebhookURL string        `env:"OPERATOR_ALERT_WEBHOOK_URL" secret:"true"`
	AuditSIEMEndpoint       string        `env:"AUDIT_SIEM_ENDPOINT" secret:"true"`
	AuditSIEMAuthToken      string        `env:"AUDIT_SIEM_AUTH_TOKEN" secret:"true"`
	AuditSIEMBatchSize      int           `env:"AUDIT_SIEM_BATCH_SIZE" default:"100"`
	AuditSIEMFlushInterval  time.Duration `env:"AUDIT_SIEM_FLUSH_INTERVAL" default:"10s"`
	AuditDLQReclaimBatch    int           `env:"AUDIT_DLQ_RECLAIM_BATCH" default:"200"`
	// AuditDLQMaxAgeDays bounds how long a deadletter row may live before the
	// DLQ retention reaper drops it. 0 disables the sweep, useful for
	// installations where operators want to retain forever and rely on
	// manual triage. Default is 30 days.
	AuditDLQMaxAgeDays int `env:"AUDIT_DLQ_MAX_AGE_DAYS" default:"30"`
	// AuditDLQMaxReclaimAttempts caps how many times the reclaimer will retry
	// a single DLQ row's chain insert. After this many failures the row is
	// skipped (it stays in the DLQ for operator triage) and the
	// strait_audit_reclaimer_abandoned_total metric is bumped. 0 disables
	// the cap entirely (legacy behavior). Default is 10.
	AuditDLQMaxReclaimAttempts int   `env:"AUDIT_DLQ_MAX_RECLAIM_ATTEMPTS" default:"10"`
	AuditExportRowCapDefault   int64 `env:"AUDIT_EXPORT_ROW_CAP_DEFAULT" default:"1000000"`

	// Database connection pool tuning. DBMaxConns is the budget of one process,
	// split into one pool per path; a per-path size of 0 takes that path's share.
	DBMaxConns           int32 `env:"DB_MAX_CONNS" default:"50"`
	DBMinConns           int32 `env:"DB_MIN_CONNS" default:"10"`
	DBAPIMaxConns        int32 `env:"DB_API_MAX_CONNS" default:"0"`
	DBTriggerMaxConns    int32 `env:"DB_TRIGGER_MAX_CONNS" default:"0"`
	DBDispatchMaxConns   int32 `env:"DB_DISPATCH_MAX_CONNS" default:"0"`
	DBTimerMaxConns      int32 `env:"DB_TIMER_MAX_CONNS" default:"0"`
	DBBackgroundMaxConns int32 `env:"DB_BACKGROUND_MAX_CONNS" default:"0"`
	DBAnalyticsMaxConns  int32 `env:"DB_ANALYTICS_MAX_CONNS" default:"0"`
	DBLockMaxConns       int32 `env:"DB_LOCK_MAX_CONNS" default:"0"`

	DBMaxConnLifetime   time.Duration `env:"DB_MAX_CONN_LIFETIME" default:"30m"`
	DBMaxConnIdleTime   time.Duration `env:"DB_MAX_CONN_IDLE_TIME" default:"5m"`
	DBHealthCheckPeriod time.Duration `env:"DB_HEALTH_CHECK_PERIOD" default:"30s"`
	// HealthSampleInterval and HealthCheckTimeout pace the background sampler
	// whose verdict the health endpoints answer from.
	HealthSampleInterval time.Duration `env:"HEALTH_SAMPLE_INTERVAL" default:"2s"`
	HealthCheckTimeout   time.Duration `env:"HEALTH_CHECK_TIMEOUT" default:"2s"`
	DBStatementTimeout   time.Duration `env:"DB_STATEMENT_TIMEOUT" default:"30s"`

	// MVCC horizon guardrails. These prevent stray long transactions
	// from pinning pg_xmin and blocking autovacuum on hot queue tables.
	DBIdleInTransactionTimeout         time.Duration `env:"DB_IDLE_IN_TRANSACTION_TIMEOUT" default:"30s"`
	DBLockTimeout                      time.Duration `env:"DB_LOCK_TIMEOUT" default:"5s"`
	DBTransactionTimeout               time.Duration `env:"DB_TRANSACTION_TIMEOUT" default:"60s"`
	DBLongTxnAlertThreshold            time.Duration `env:"DB_LONG_TXN_ALERT_THRESHOLD" default:"60s"`
	DBWatchdogInterval                 time.Duration `env:"DB_WATCHDOG_INTERVAL" default:"15s"`
	DBWatchdogEnabled                  bool          `env:"DB_WATCHDOG_ENABLED" default:"true"`
	DBBackpressureDisabled             bool          `env:"DB_BACKPRESSURE_DISABLED" default:"false"`
	DBBackpressureSampleInterval       time.Duration `env:"DB_BACKPRESSURE_SAMPLE_INTERVAL" default:"100ms"`
	DBBackpressureAcquireWaitThreshold time.Duration `env:"DB_BACKPRESSURE_ACQUIRE_WAIT_THRESHOLD" default:"50ms"`
	DBBackpressureOccupancyThreshold   float64       `env:"DB_BACKPRESSURE_OCCUPANCY_THRESHOLD" default:"0.90"`
	// DBBackpressureReadOccupancyThreshold is the share of the pool that reads
	// may occupy. DBBackpressureOccupancyThreshold is the share for writes.
	DBBackpressureReadOccupancyThreshold float64 `env:"DB_BACKPRESSURE_READ_OCCUPANCY_THRESHOLD" default:"0.85"`
	// DBBackpressureMaxWait is how long a request waits for a slot before it is
	// shed. Zero sheds a request that finds the pool full without waiting. The
	// analytics pool has a longer wait of its own, which zero turns off too.
	DBBackpressureMaxWait time.Duration `env:"DB_BACKPRESSURE_MAX_WAIT" default:"75ms"`

	// QueuePgQueTickInterval is how often the ready-event log closes a batch.
	QueuePgQueTickInterval time.Duration `env:"QUEUE_PGQUE_TICK_INTERVAL" default:"50ms"`
	// QueuePgQueTickIdleInterval is the longest the background ticker waits between two calls that
	// made no tick. A call that made one goes back to QueuePgQueTickInterval.
	QueuePgQueTickIdleInterval time.Duration `env:"QUEUE_PGQUE_TICK_IDLE_INTERVAL" default:"1s"`
	// QueueWakePollGap is the least time between two polls that a wake causes. It is what a run
	// that arrives among others waits for its poll; the gap doubles up to QueueWakePollGapMax
	// while polls claim many runs.
	QueueWakePollGap              time.Duration `env:"QUEUE_WAKE_POLL_GAP" default:"40ms"`
	QueueWakePollGapMax           time.Duration `env:"QUEUE_WAKE_POLL_GAP_MAX" default:"40ms"`
	QueuePgQueMaintenanceInterval time.Duration `env:"QUEUE_PGQUE_MAINTENANCE_INTERVAL" default:"30s"`
	QueuePgQueRotationPeriod      time.Duration `env:"QUEUE_PGQUE_ROTATION_PERIOD" default:"5m"`

	// DLQ caps and overflow policy.
	DLQMaxPerProject  int    `env:"DLQ_MAX_PER_PROJECT" default:"10000"`
	DLQMaxPerJob      int    `env:"DLQ_MAX_PER_JOB" default:"1000"`
	DLQOverflowPolicy string `env:"DLQ_OVERFLOW_POLICY" default:"drop_oldest"`

	// RateLimitRequests is the per-IP flood guard for requests that carry no API key and
	// no project. It stays on by default because nothing else limits that traffic.
	// The per-key default below is off until an operator sets it: a project with no
	// configured limit is not throttled by a built-in number (REST-107). The supported
	// way to cap every project is `default.rest_requests_per_minute` in USAGE_LIMITS.
	RateLimitRequests int           `env:"RATE_LIMIT_REQUESTS" default:"100"`
	RateLimitWindow   time.Duration `env:"RATE_LIMIT_WINDOW" default:"1m"`

	DefaultAPIKeyRateLimit      int `env:"DEFAULT_API_KEY_RATE_LIMIT" default:"0" secret:"false"`
	DefaultAPIKeyRateWindowSecs int `env:"DEFAULT_API_KEY_RATE_WINDOW_SECS" default:"60" secret:"false"`

	TriggerRateLimitRequests int           `env:"TRIGGER_RATE_LIMIT_REQUESTS" default:"10"`
	TriggerRateLimitWindow   time.Duration `env:"TRIGGER_RATE_LIMIT_WINDOW" default:"1m"`

	// RouteRateLimitMultiplier scales the fixed per-route limits, such as the 30 job creations
	// a minute per address. A test backend that serves a whole suite from one address sets it so
	// the suite's own setup calls are not refused. Load refuses a value below 1, and a value above 1
	// unless STRAIT_ENV is development, dev, or test, so a deployment cannot loosen its limits with it.
	RouteRateLimitMultiplier int `env:"ROUTE_RATE_LIMIT_MULTIPLIER" default:"1"`

	RequestTimeout      time.Duration `env:"REQUEST_TIMEOUT" default:"30s"`
	MaxRequestBodySize  int64         `env:"MAX_REQUEST_BODY_SIZE" default:"1048576"`
	MaxBulkTriggerItems int           `env:"MAX_BULK_TRIGGER_ITEMS" default:"500"`

	// CORS settings
	CORSAllowedOrigins   []string `env:"CORS_ALLOWED_ORIGINS"`
	CORSAllowCredentials bool     `env:"CORS_ALLOW_CREDENTIALS" default:"false"`

	// TrustedProxies is a comma-separated list of CIDR ranges (or single IPs)
	// that are allowed to set the X-Forwarded-For header. When empty (the
	// default), X-Forwarded-For is ignored entirely and the connection's
	// RemoteAddr is used for rate-limit / lockout accounting. This prevents
	// clients from spoofing their source IP by adding their own XFF entries.
	TrustedProxies []string `env:"TRUSTED_PROXIES"`

	WorkerPartitions       []string `env:"WORKER_PARTITIONS"`
	WorkerPartitionWeights string   `env:"WORKER_PARTITION_WEIGHTS"`
	AdaptiveConcurrencyMin int      `env:"ADAPTIVE_CONCURRENCY_MIN" default:"5"`
	AdaptiveConcurrencyMax int      `env:"ADAPTIVE_CONCURRENCY_MAX" default:"100"`
	DBPgBouncerMode        bool     `env:"DB_PGBOUNCER_MODE" default:"false"`
	DBPgBouncerPrepared    bool     `env:"DB_PGBOUNCER_PREPARED_STATEMENTS" default:"false"`
	DBTraceStatements      bool     `env:"DB_TRACE_STATEMENTS" default:"false"`

	WorkerDrainTimeout time.Duration `env:"WORKER_DRAIN_TIMEOUT" default:"30s"`

	// WorkerCompletionWindow is how long a run completion waits for others
	// before they are written as one batch. It applies only while another batch
	// is being written; zero writes each completion alone.
	WorkerCompletionWindow time.Duration `env:"WORKER_COMPLETION_WINDOW" default:"5ms"`

	// WorkerEventChannelSize configures the buffered capacity of the executor's
	// internal run-lifecycle event channel. Increasing this value trades memory
	// for tolerance of bursty subscriber latency before events start dropping.
	WorkerEventChannelSize int `env:"WORKER_EVENT_CHANNEL_SIZE" default:"1024"`

	// SchedulerComponentShutdownTimeout bounds how long Scheduler.Stop will wait
	// for any single background component to exit before emitting a warning and
	// moving on. A stuck component past this deadline increments
	// strait.scheduler.shutdown_timeouts_total and is reported in logs.
	SchedulerComponentShutdownTimeout time.Duration `env:"SCHEDULER_COMPONENT_SHUTDOWN_TIMEOUT" default:"15s"`

	// BackpressureSamplerInterval controls how often the scheduler samples
	// per-project backpressure token buckets to populate the
	// strait.queue.backpressure_tokens_available gauge. Set to 0 to disable
	// the sampler; the gauge will simply report no points.
	BackpressureSamplerInterval time.Duration `env:"BACKPRESSURE_SAMPLER_INTERVAL" default:"15s"`

	// BackpressureEnabled gates the per-project enqueue token bucket. Keep this
	// enabled in production unless an upstream limiter is enforcing equivalent
	// tenant isolation.
	BackpressureEnabled bool `env:"BACKPRESSURE_ENABLED" default:"true"`

	// BackpressureDefaultMaxTokens controls the initial burst capacity for
	// projects without an explicit project_rate_limits row.
	BackpressureDefaultMaxTokens int `env:"BACKPRESSURE_DEFAULT_MAX_TOKENS" default:"1000" secret:"false"`

	// BackpressureDefaultRefillPerSec controls the steady-state accepted enqueue
	// rate per project for projects without an explicit project_rate_limits row.
	BackpressureDefaultRefillPerSec int `env:"BACKPRESSURE_DEFAULT_REFILL_PER_SEC" default:"500"`

	// BackpressureLocalLeaseSize controls how many DB-backed project tokens a
	// process reserves at once before serving single-run admissions from memory.
	// Set to 1 for strict per-trigger DB accounting.
	BackpressureLocalLeaseSize int `env:"BACKPRESSURE_LOCAL_LEASE_SIZE" default:"32"`

	// RBAC permission cache
	PermissionCacheTTL time.Duration `env:"PERMISSION_CACHE_TTL" default:"5m"`

	// ProjectQuotaCacheTTL bounds how long a cached project quota row may be
	// reused before refetching. Quotas change rarely (admin updates) so a short TTL is a safe trade-off against fresh
	// reads on every trigger/SDK call. Set to 0 to disable caching.
	ProjectQuotaCacheTTL time.Duration `env:"PROJECT_QUOTA_CACHE_TTL" default:"60s"`

	// UsageLimits is the per-project usage limit config as JSON: an instance-wide
	// "default" set and a "projects" map keyed by project id. Empty means no limits.
	// See internal/usage for the keys. A bad value fails start.
	UsageLimits string `env:"USAGE_LIMITS"`
	// UsageEnforcement is enforce (refuse past a limit), warn (allow and report), or
	// disabled (skip the check; meters are still recorded).
	UsageEnforcement string `env:"USAGE_ENFORCEMENT" default:"enforce"`

	// Worker/Executor timeouts
	WebhookTimeout             time.Duration `env:"WEBHOOK_TIMEOUT" default:"10s"`
	WebhookIdleConnTimeout     time.Duration `env:"WEBHOOK_IDLE_CONN_TIMEOUT" default:"1m"`
	ExecutorHTTPTimeout        time.Duration `env:"EXECUTOR_HTTP_TIMEOUT" default:"5m"`
	ExecutorIdleConnTimeout    time.Duration `env:"EXECUTOR_IDLE_CONN_TIMEOUT" default:"1m30s"`
	ExecutionTraceMode         string        `env:"EXECUTION_TRACE_MODE" default:"off"`
	AdaptiveTimeoutEnabled     bool          `env:"ADAPTIVE_TIMEOUT_ENABLED" default:"false"`
	WebhookDispatchTimeout     time.Duration `env:"WEBHOOK_DISPATCH_TIMEOUT" default:"15s"`
	WebhookMaxPayloadBytes     int64         `env:"WEBHOOK_MAX_PAYLOAD_BYTES" default:"1048576"`
	WebhookConcurrency         int           `env:"WEBHOOK_CONCURRENCY" default:"50"`
	WebhookHostConcurrency     int           `env:"WEBHOOK_HOST_CONCURRENCY" default:"10"`
	WebhookMaxIdleConns        int           `env:"WEBHOOK_MAX_IDLE_CONNS" default:"100"`
	WebhookMaxIdleConnsPerHost int           `env:"WEBHOOK_MAX_IDLE_CONNS_PER_HOST" default:"50"`
	WebhookBatchEnabled        bool          `env:"WEBHOOK_BATCH_ENABLED" default:"false"`
	WebhookMaxBatchSize        int           `env:"WEBHOOK_MAX_BATCH_SIZE" default:"50"`

	// Worker settings
	WebhookMaxAttempts       int `env:"WEBHOOK_MAX_ATTEMPTS" default:"3"`
	DefaultJobMaxAttempts    int `env:"DEFAULT_JOB_MAX_ATTEMPTS" default:"3"`
	DefaultJobTimeoutSecs    int `env:"DEFAULT_JOB_TIMEOUT_SECS" default:"300"`
	DefaultJobMaxConcurrency int `env:"DEFAULT_JOB_MAX_CONCURRENCY" default:"0"`
	WorkerQueueSize          int `env:"WORKER_QUEUE_SIZE" default:"0"`
	MaxDequeueBatchSize      int `env:"MAX_DEQUEUE_BATCH_SIZE" default:"50"`

	// Scheduler settings
	WorkflowRetention        time.Duration `env:"WORKFLOW_RETENTION" default:"720h"`
	EventTriggerRetention    time.Duration `env:"EVENT_TRIGGER_RETENTION"`
	IndexMaintenanceInterval time.Duration `env:"INDEX_MAINTENANCE_INTERVAL" default:"24h"`
	ReaperDeleteBatchSize    int           `env:"REAPER_DELETE_BATCH_SIZE" default:"5000"`
	TerminalArchiveEnabled   bool          `env:"TERMINAL_ARCHIVE_ENABLED" default:"true"`
	PartitionReclaimEnabled  bool          `env:"PARTITION_RECLAIM_ENABLED" default:"false"`
	PartitionReclaimInterval time.Duration `env:"PARTITION_RECLAIM_INTERVAL" default:"24h"`
	PartitionReclaimSafety   int           `env:"PARTITION_RECLAIM_SAFETY_MONTHS" default:"2"`
	StalledWorkflowThreshold time.Duration `env:"WF_STALL_THRESHOLD" default:"15m"`
	StalledWorkflowAction    string        `env:"WF_STALL_ACTION" default:"reconcile"`
	DependencyStatusCacheTTL time.Duration `env:"DEPENDENCY_STATUS_CACHE_TTL" default:"5s"`

	// Workflow settings
	MaxWorkflowNestingDepth int `env:"MAX_WORKFLOW_NESTING_DEPTH" default:"10"`

	// SSE settings
	SSEKeepaliveInterval  time.Duration `env:"SSE_KEEPALIVE_INTERVAL" default:"15s"`
	SSEMaxConns           int64         `env:"SSE_MAX_CONNS" default:"5000"`
	SSEMaxConnsPerProject int64         `env:"SSE_MAX_CONNS_PER_PROJECT" default:"100"`
	SSEMaxConnDuration    time.Duration `env:"SSE_MAX_CONN_DURATION" default:"30m"`
	SSEWriteTimeout       time.Duration `env:"SSE_WRITE_TIMEOUT" default:"10s"`

	// Idempotency settings. IdempotencyFailOpen=false (the default) makes
	// the middleware return 503 when the idempotency store is unavailable,
	// so non-idempotent operations are never executed twice during a DB
	// outage. Setting it to true degrades to "no dedupe" on store errors.
	IdempotencyFailOpen       bool          `env:"IDEMPOTENCY_FAIL_OPEN" default:"false"`
	IdempotencyCleanupTimeout time.Duration `env:"IDEMPOTENCY_CLEANUP_TIMEOUT" default:"5s"`

	// Log drain settings
	LogDrainWorkerInterval time.Duration `env:"LOG_DRAIN_WORKER_INTERVAL" default:"1s"`
	// LogDrainAllowedPrivateHosts lists the private destinations a log drain may
	// reach, as host names, IP addresses, or CIDR ranges. Empty refuses every
	// private and loopback drain endpoint. It applies to log drains only; the
	// SSRF guard of webhooks, job dispatch, and notifications is not affected.
	LogDrainAllowedPrivateHosts []string      `env:"LOG_DRAIN_ALLOWED_PRIVATE_HOSTS"`
	MemoryPressureThresholdPct  float64       `env:"MEMORY_PRESSURE_THRESHOLD_PCT" default:"0"`
	JobCacheTTL                 time.Duration `env:"JOB_CACHE_TTL" default:"5m"`
	VersionCacheTTL             time.Duration `env:"VERSION_CACHE_TTL" default:"30m"`
	RunVersionCacheTTL          time.Duration `env:"RUN_VERSION_CACHE_TTL" default:"10m"`
	APIKeyCacheTTL              time.Duration `env:"API_KEY_CACHE_TTL" default:"60s" secret:"false"`
	JobHealthCacheTTL           time.Duration `env:"JOB_HEALTH_CACHE_TTL" default:"5m"`
	EndpointGuardCacheTTL       time.Duration `env:"ENDPOINT_GUARD_CACHE_TTL" default:"1s"`

	EndpointHealthSuccessSampleInterval  time.Duration `env:"ENDPOINT_HEALTH_SUCCESS_SAMPLE_INTERVAL" default:"1s"`
	EndpointCircuitSuccessSampleInterval time.Duration `env:"ENDPOINT_CIRCUIT_SUCCESS_SAMPLE_INTERVAL" default:"1s"`

	// JobHealthStatsCacheTTL is kept as a compatibility alias for the job
	// health stats cache added before the generalized worker cache tiers. The
	// executor uses JobHealthCacheTTL.
	JobHealthStatsCacheTTL time.Duration `env:"JOB_HEALTH_STATS_CACHE_TTL" default:"5m"`
	JobDepsCacheTTL        time.Duration `env:"JOB_DEPS_CACHE_TTL" default:"5m"`
	StatusReadModelTTL     time.Duration `env:"CACHE_STATUS_READMODEL_TTL" default:"5m"`
	DefaultRunTTLSecs      int           `env:"DEFAULT_RUN_TTL_SECS" default:"0"`
	MaxResultSize          int64         `env:"MAX_RESULT_SIZE" default:"1048576"`
	MigrationMode          string        `env:"MIGRATION_MODE" default:"auto"`
	MigrationLockTimeout   time.Duration `env:"MIGRATION_LOCK_TIMEOUT" default:"30s"`
	MaxSnoozeCount         int           `env:"MAX_SNOOZE_COUNT" default:"50"`
	DebouncePollerInterval time.Duration `env:"DEBOUNCE_POLLER_INTERVAL" default:"1s"`
	// CronFireWorkers is how many schedule fire transactions the schedule leader
	// runs at once. Each owns the projects of one shard, and holds one
	// background pool connection while it fires, so the scheduler lowers the
	// count to half of that pool at start. Zero fires one at a time. The default
	// is the most the default DB_MAX_CONNS allows, so a default start never lowers it.
	CronFireWorkers       int           `env:"CRON_FIRE_WORKERS" default:"3"`
	BatchFlushInterval    time.Duration `env:"BATCH_FLUSH_INTERVAL" default:"1s"`
	WebhookRequireTLS     bool          `env:"WEBHOOK_REQUIRE_TLS" default:"false"`
	EndpointRequireTLS    bool          `env:"ENDPOINT_REQUIRE_TLS" default:"false"`
	AllowPrivateEndpoints bool          `env:"ALLOW_PRIVATE_ENDPOINTS" default:"false"`
	DefaultRegion         string        `env:"DEFAULT_REGION" default:"iad"`
	ExternalAPIURL        string        `env:"EXTERNAL_API_URL"`

	// ClickHouse (optional analytics)
	ClickHouseEnabled       bool          `env:"CLICKHOUSE_ENABLED" default:"false"`
	ClickHouseURL           string        `env:"CLICKHOUSE_URL" secret:"true"`
	ClickHouseDatabase      string        `env:"CLICKHOUSE_DATABASE" default:"strait"`
	ClickHouseBatchSize     int           `env:"CLICKHOUSE_BATCH_SIZE" default:"1000"`
	ClickHouseFlushInterval time.Duration `env:"CLICKHOUSE_FLUSH_INTERVAL" default:"5s"`
	ClickHouseExportEnabled bool          `env:"CLICKHOUSE_EXPORT_ENABLED" default:"false"`

	// OTel metrics push
	OTLPMetricEndpoint string `env:"OTLP_METRIC_ENDPOINT"`
	OTLPMetricEnabled  bool   `env:"OTLP_METRIC_ENABLED" default:"false"`

	// Email notification channel sender
	ResendAPIKey    string `env:"RESEND_API_KEY" secret:"true"`
	ResendFromEmail string `env:"RESEND_FROM_EMAIL"`

	// Sentry error tracking
	SentryDSN                     string  `env:"SENTRY_DSN" secret:"true"`
	SentryEnvironment             string  `env:"SENTRY_ENVIRONMENT" default:"development"`
	SentryTracesSampleRate        float64 `env:"SENTRY_TRACES_SAMPLE_RATE" default:"0.1"`
	SentryRelease                 string  `env:"SENTRY_RELEASE"`
	SentryDebug                   bool    `env:"SENTRY_DEBUG" default:"false"`
	SentryMaxBreadcrumbs          int     `env:"SENTRY_MAX_BREADCRUMBS" default:"100"`
	SentryMaxSpans                int     `env:"SENTRY_MAX_SPANS" default:"1000"`
	SentryMaxErrorDepth           int     `env:"SENTRY_MAX_ERROR_DEPTH" default:"100"`
	SentryStrictTraceContinuation bool    `env:"SENTRY_STRICT_TRACE_CONTINUATION" default:"false"`
	SentrySchedulerCheckIns       bool    `env:"SENTRY_SCHEDULER_CHECKINS" default:"false"`
	SentrySchedulerCheckInPrefix  string  `env:"SENTRY_SCHEDULER_CHECKIN_PREFIX" default:"strait-scheduler"`

	// Pyroscope continuous profiling
	PyroscopeEndpoint  string `env:"PYROSCOPE_ENDPOINT"`
	PyroscopeAuthToken string `env:"PYROSCOPE_AUTH_TOKEN" secret:"true"`

	// Debug tools
	ProfilingEnabled            bool     `env:"STRAIT_PROFILING_ENABLED" default:"false"`
	ProfilingAPIEnabled         bool     `env:"STRAIT_PROFILING_API_ENABLED" default:"true"`
	ProfilingManagementEnabled  bool     `env:"STRAIT_PROFILING_MANAGEMENT_ENABLED" default:"false"`
	ProfilingManagementBindAddr string   `env:"STRAIT_PROFILING_MANAGEMENT_BIND_ADDR" default:"127.0.0.1"`
	ProfilingManagementPort     int      `env:"STRAIT_PROFILING_MANAGEMENT_PORT" default:"18080"`
	ProfilingMutexFraction      int      `env:"STRAIT_PROFILING_MUTEX_FRACTION" default:"100"`
	ProfilingBlockRate          int      `env:"STRAIT_PROFILING_BLOCK_RATE" default:"100000"`
	ProfilingSecret             string   `env:"STRAIT_PROFILING_SECRET" secret:"true"`
	ProfilingAllowedCIDRs       []string `env:"STRAIT_PROFILING_ALLOWED_CIDRS"`
	DebugStatsviz               bool     `env:"DEBUG_STATSVIZ" default:"false"`

	// ConfigStrict turns an unknown STRAIT_ environment variable from a startup
	// warning into a startup error.
	ConfigStrict bool `env:"STRAIT_CONFIG_STRICT" default:"false"`

	// gRPC server settings.
	GRPCEnabled bool `env:"GRPC_ENABLED" default:"true"`
	// GatewayID names a gateway in the database. Each process adds a random end to it. Empty uses the hostname.
	GatewayID                string        `env:"GATEWAY_ID"`
	GRPCBindAddr             string        `env:"GRPC_BIND_ADDR" default:"127.0.0.1"`
	GRPCPort                 int           `env:"GRPC_PORT" default:"50051"`
	GRPCAllowPlaintext       bool          `env:"GRPC_ALLOW_PLAINTEXT" default:"false"`
	GRPCTLSCertPath          string        `env:"GRPC_TLS_CERT_PATH"`
	GRPCTLSKeyPath           string        `env:"GRPC_TLS_KEY_PATH" secret:"false"`
	GRPCKeepaliveTime        time.Duration `env:"GRPC_KEEPALIVE_TIME" default:"30s"`
	GRPCKeepaliveTimeout     time.Duration `env:"GRPC_KEEPALIVE_TIMEOUT" default:"10s"`
	GRPCPubsubStartupTimeout time.Duration `env:"GRPC_PUBSUB_STARTUP_TIMEOUT" default:"30s"`

	// gRPC Worker connection management.
	WorkerHeartbeatTimeout        time.Duration `env:"WORKER_HEARTBEAT_TIMEOUT" default:"30s"`
	WorkerDBSyncInterval          time.Duration `env:"WORKER_DB_SYNC_INTERVAL" default:"15s"`
	WorkerDisconnectSweepInterval time.Duration `env:"WORKER_DISCONNECT_SWEEP_INTERVAL" default:"10s"`
	WorkerDisconnectAckTimeout    time.Duration `env:"WORKER_DISCONNECT_ACK_TIMEOUT" default:"5s"`
}

const day = 24 * time.Hour

// Load reads configuration from environment variables.
func Load() (*Config, error) { return LoadForMode("") }

// LoadForMode is Load with MODE replaced by modeOverride, unless that is empty.
// The checks that depend on the mode see the one the process runs in.
func LoadForMode(modeOverride string) (*Config, error) {
	var cfg Config

	loader := aconfig.LoaderFor(&cfg, aconfig.Config{
		SkipFiles: true,
		SkipFlags: true,
	})
	if err := loader.Load(); err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}

	if err := checkLegacyEnvNames(slog.Default(), os.LookupEnv); err != nil {
		return nil, err
	}

	if modeOverride != "" {
		cfg.Mode = modeOverride
	}

	// Post-load: parse comma-separated lists with whitespace trimming.
	cfg.EncryptionKeyOld = parseCSVEnv("ENCRYPTION_KEY_OLD")

	// Legacy: support EVENT_TRIGGER_RETENTION_DAYS as days -> duration.
	if cfg.EventTriggerRetention == 0 && cfg.EventTriggerRetentionDays > 0 {
		cfg.EventTriggerRetention = time.Duration(cfg.EventTriggerRetentionDays) * day
	}

	// Encryption key mirroring.
	if cfg.EncryptionKey == "" {
		cfg.EncryptionKey = cfg.SecretEncryptionKey
	}
	if cfg.SecretEncryptionKey == "" {
		cfg.SecretEncryptionKey = cfg.EncryptionKey
	}

	warnRemovedEnvVars(slog.Default(), os.LookupEnv)
	if err := checkUnknownStraitEnv(slog.Default(), os.Environ(), cfg.ConfigStrict); err != nil {
		return nil, err
	}

	if err := validateLoaded(&cfg); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	slog.Info("config loaded",
		"mode", cfg.Mode,
		"port", cfg.Port,
		"worker_concurrency", cfg.WorkerConcurrency,
		"poll_interval", cfg.PollerInterval,
		"db_max_conns", cfg.DBMaxConns,
	)

	return &cfg, nil
}

// validateLoaded runs the post-load validation gauntlet on a populated
// Config: required fields, enumerated values, URL parsing,
// CORS policy, and audit subsystem invariants. It mutates cfg in a few
// well-defined cases (the pre-refactor behavior of Load, and the blank CORS
// origins it drops). Returns a *domain.ConfigError pinpointing the offending
// field, or nil on success.
func validateLoaded(cfg *Config) error {
	validators := []func(*Config) error{
		validateRequiredConfig,
		validatePortConfig,
		validateModeConfig,
		validateProfilingConfig,
		validateProfilingSecretRequired,
		validateAuthConfig,
		validateSignInConfig,
		validateRedisConfig,
		validateMigrationConfig,
		validateDatabaseURLShape,
		validateDatabaseConfig,
		validateClickHouseConfig,
		validateClickHouseURLShape,
		validateEncryptionConfig,
		validateKeyProviderConfig,
		validateCORSConfig,
		validateRouteRateLimitConfig,
		validateAuditConfig,
		validateOperatorAlertConfig,
		validateEmailConfig,
		validateWorkerStreamConfig,
		validateUsageConfig,
		validateBlobConfig,
	}
	for _, validate := range validators {
		if err := validate(cfg); err != nil {
			return err
		}
	}
	return nil
}

func validateRequiredConfig(cfg *Config) error {
	if cfg.DatabaseURL == "" {
		return &domain.ConfigError{Field: databaseURLVar, Message: "is required"}
	}
	if cfg.InternalSecret == "" {
		return &domain.ConfigError{Field: "INTERNAL_SECRET", Message: "is required"}
	}
	if len(cfg.InternalSecret) < 16 {
		return &domain.ConfigError{Field: "INTERNAL_SECRET", Message: "must be at least 16 characters"}
	}
	return nil
}

func validateAuthConfig(cfg *Config) error {
	if len(cfg.JWTSigningKey) < 32 {
		return &domain.ConfigError{Field: "JWT_SIGNING_KEY", Message: "must be at least 32 characters"}
	}
	return nil
}

func validateRedisConfig(cfg *Config) error {
	if cfg.RedisURL != "" {
		u, err := url.Parse(cfg.RedisURL)
		if err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") {
			return &domain.ConfigError{Field: "REDIS_URL", Message: "must be a valid redis:// or rediss:// URL"}
		}
	}
	if cfg.RedisURL == "" && (cfg.RedisSentinelMaster == "" || len(cfg.RedisSentinelAddrs) == 0) {
		return &domain.ConfigError{Field: "REDIS_URL", Message: "is required unless REDIS_SENTINEL_MASTER and REDIS_SENTINEL_ADDRS are configured"}
	}
	return nil
}

func validateMigrationConfig(cfg *Config) error {
	switch cfg.MigrationMode {
	case "auto", "manual", "validate":
		return nil
	default:
		return &domain.ConfigError{Field: "MIGRATION_MODE", Message: "must be auto, manual, or validate"}
	}
}

func validateDatabaseConfig(cfg *Config) error {
	for _, database := range []struct{ field, url string }{
		{field: databaseURLVar, url: cfg.DatabaseURL},
		{field: "DATABASE_DIRECT_URL", url: cfg.DatabaseDirectURL},
		{field: "DATABASE_PLATFORM_URL", url: cfg.DatabasePlatformURL},
		{field: "DATABASE_PURGE_URL", url: cfg.DatabasePurgeURL},
	} {
		if database.url == "" && database.field != databaseURLVar {
			continue
		}
		err := ValidateDatabaseSSLMode(database.field, database.url, cfg.DeploymentEnvironment, cfg.DatabaseAllowInsecureLocal)
		if err != nil {
			return err
		}
	}
	return nil
}

// secureSSLModes are the libpq sslmode values that never use an unencrypted
// connection. The rest either allow one or fall back to it, as "prefer", the
// default when sslmode is unset, does.
var secureSSLModes = map[string]bool{
	"require":     true,
	"verify-ca":   true,
	"verify-full": true,
}

// databaseSSLMode extracts the (lowercased) sslmode from a postgres URL or a
// keyword/value DSN. It returns "" when sslmode is not specified at all, and
// "repeated" for a DSN that gives it twice, which the driver reads differently.
func databaseSSLMode(databaseURL string) string {
	if u, err := url.Parse(databaseURL); err == nil && u.Scheme != "" {
		return strings.ToLower(strings.TrimSpace(u.Query().Get("sslmode")))
	}
	mode, seen := "", 0
	for field := range strings.FieldsSeq(databaseURL) {
		if k, v, _ := strings.Cut(field, "="); k == "sslmode" {
			mode = strings.ToLower(v)
			seen++
		}
	}
	if seen > 1 {
		return "repeated"
	}
	return mode
}

// databaseURLVar names the server's main connection string.
const databaseURLVar = "DATABASE_URL"

// isPostgresURL reports whether u has a scheme the driver reads as a URL.
func isPostgresURL(u *url.URL) bool {
	return u.Scheme == "postgres" || u.Scheme == "postgresql"
}

// ValidateDatabaseSSLMode rejects a database URL, the value of the variable named
// field, that would permit an unencrypted connection outside development. An unset
// sslmode is rejected as well: libpq treats it as "prefer", which silently uses a
// plaintext connection when the server does not advertise TLS. allowInsecureLocal
// permits sslmode=disable, and nothing else, in a URL whose every host is local.
func ValidateDatabaseSSLMode(field, databaseURL, environment string, allowInsecureLocal bool) error {
	sslMode := databaseSSLMode(databaseURL)
	if IsRelaxedDeploymentEnvironment(environment) {
		if sslMode == "disable" {
			slog.Warn(field + " has sslmode=disable; connections are not encrypted")
		}
		return nil
	}
	switch {
	case secureSSLModes[sslMode]:
		return nil
	case sslMode == "":
		return &domain.ConfigError{Field: field, Message: "sslmode must be set to require, verify-ca, or verify-full in non-development environments (an unset sslmode defaults to 'prefer' and can use an unencrypted connection)"}
	case sslMode == "disable" && allowInsecureLocal:
		return validateLocalDatabaseHosts(field, databaseURL)
	default:
		return &domain.ConfigError{Field: field, Message: "sslmode=" + sslMode + " is not allowed in non-development environments; use require, verify-ca, or verify-full"}
	}
}

// validateLocalDatabaseHosts refuses a URL that can reach a server that is not
// local. It reads the hosts as the driver does: a host parameter replaces the
// ones before the path, and each of a list is tried. Only a URL is accepted, so
// that there is one way to read it.
func validateLocalDatabaseHosts(field, databaseURL string) error {
	refuse := func(why string) error {
		return &domain.ConfigError{Field: field, Message: "DATABASE_ALLOW_INSECURE_LOCAL allows sslmode=disable only " + why}
	}
	u, err := url.Parse(databaseURL)
	if err != nil || !isPostgresURL(u) {
		return refuse("in a postgres:// URL")
	}
	hosts := u.Host
	if override := u.Query()["host"]; len(override) > 0 {
		hosts = override[0]
	}
	for hostport := range strings.SplitSeq(hosts, ",") {
		host, _, err := net.SplitHostPort(hostport)
		if err != nil {
			host = strings.Trim(hostport, "[]")
		}
		if !localDatabaseHost(host) {
			return refuse("for loopback, unix socket, or single-label hosts, not " + strconv.Quote(host))
		}
	}
	return nil
}

// singleLabelHost is a name with no dot, such as a compose service. It starts
// with a letter, so no numeric form of an address matches.
var singleLabelHost = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_-]*$`)

func localDatabaseHost(host string) bool {
	if strings.HasPrefix(host, "/") {
		return true
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		return addr.Unmap().IsLoopback()
	}
	return singleLabelHost.MatchString(host)
}

func validateClickHouseConfig(cfg *Config) error {
	if cfg.ClickHouseEnabled && cfg.ClickHouseURL == "" {
		return &domain.ConfigError{Field: "CLICKHOUSE_URL", Message: "is required when CLICKHOUSE_ENABLED=true"}
	}
	return nil
}

// validateEncryptionConfig requires the key. Every HTTP job signs its calls with
// a secret sealed under it, and dispatch refuses an unsigned call, so a server
// without the key would accept jobs it can never run.
func validateEncryptionConfig(cfg *Config) error {
	if cfg.EncryptionKey == "" {
		return &domain.ConfigError{Field: "ENCRYPTION_KEY", Message: "is required: generate one with openssl rand -base64 32"}
	}
	return nil
}

// dropBlankEntries trims each entry of a comma-separated setting and drops the ones that are
// empty, so a stray comma never becomes an empty rule.
func dropBlankEntries(entries []string) []string {
	kept := make([]string, 0, len(entries))
	for _, entry := range entries {
		if trimmed := strings.TrimSpace(entry); trimmed != "" {
			kept = append(kept, trimmed)
		}
	}
	return kept
}

func validateCORSConfig(cfg *Config) error {
	cfg.CORSAllowedOrigins = dropBlankEntries(cfg.CORSAllowedOrigins)
	for _, origin := range cfg.CORSAllowedOrigins {
		if origin == "*" && cfg.CORSAllowCredentials {
			return &domain.ConfigError{
				Field:   "CORS_ALLOWED_ORIGINS",
				Message: "wildcard origin (*) is not allowed when CORS_ALLOW_CREDENTIALS is true",
			}
		}
		if origin == "*" {
			if !IsRelaxedDeploymentEnvironment(cfg.DeploymentEnvironment) {
				return &domain.ConfigError{
					Field:   "CORS_ALLOWED_ORIGINS",
					Message: "wildcard origin (*) is not allowed in non-development environments",
				}
			}
			slog.Warn("CORS_ALLOWED_ORIGINS is set to wildcard (*); consider restricting to specific origins in production")
		}
	}
	if len(cfg.CORSAllowedOrigins) == 0 && !IsRelaxedDeploymentEnvironment(cfg.DeploymentEnvironment) {
		slog.Info("CORS_ALLOWED_ORIGINS is empty; cross-origin browser access is denied")
	}
	return nil
}

func IsRelaxedDeploymentEnvironment(environment string) bool {
	switch strings.ToLower(strings.TrimSpace(environment)) {
	case "development", "dev", "test":
		return true
	default:
		return false
	}
}

// maxRouteRateLimitMultiplier bounds the multiplier so a per-route limit cannot overflow.
const maxRouteRateLimitMultiplier = 1000

func validateRouteRateLimitConfig(cfg *Config) error {
	multiplier := cfg.RouteRateLimitMultiplier
	switch {
	case multiplier < 1 || multiplier > maxRouteRateLimitMultiplier:
		return &domain.ConfigError{
			Field:   "ROUTE_RATE_LIMIT_MULTIPLIER",
			Message: fmt.Sprintf("must be between 1 and %d", maxRouteRateLimitMultiplier),
		}
	case multiplier > 1 && !IsRelaxedDeploymentEnvironment(cfg.DeploymentEnvironment):
		return &domain.ConfigError{
			Field:   "ROUTE_RATE_LIMIT_MULTIPLIER",
			Message: "must be 1 unless STRAIT_ENV is development, dev, or test",
		}
	}
	return nil
}

//nolint:cyclop,gocognit,gocyclo,maintidx // one check per setting, the first failure is reported
func validateAuditConfig(cfg *Config) error {
	if cfg.AuditRetentionDefaultDays < 0 {
		return &domain.ConfigError{Field: envAuditRetentionDays, Message: mustBeNonNegative}
	}
	if cfg.AuditRetentionDefaultDays > 0 && cfg.AuditRetentionDefaultDays < domain.MinRecordRetentionDays {
		return &domain.ConfigError{
			Field:   envAuditRetentionDays,
			Message: fmt.Sprintf("must be 0 (disabled) or >= %d", domain.MinRecordRetentionDays),
		}
	}
	if cfg.AuditRetentionDefaultDays > domain.MaxAuditRetentionDays {
		return &domain.ConfigError{
			Field:   envAuditRetentionDays,
			Message: fmt.Sprintf("must be <= %d", domain.MaxAuditRetentionDays),
		}
	}
	if cfg.AuditAsyncBufferSize < minAuditAsyncBuffer {
		return &domain.ConfigError{Field: "AUDIT_ASYNC_BUFFER_SIZE", Message: "must be >= 256"}
	}
	if cfg.AuditDLQReclaimBatch <= 0 {
		return &domain.ConfigError{Field: "AUDIT_DLQ_RECLAIM_BATCH", Message: mustBePositive}
	}
	if cfg.AuditDLQMaxAgeDays < 0 {
		return &domain.ConfigError{Field: "AUDIT_DLQ_MAX_AGE_DAYS", Message: "must be >= 0 (0 disables retention sweep)"}
	}
	if cfg.AuditDLQMaxAgeDays > domain.MaxAuditRetentionDays {
		return &domain.ConfigError{
			Field:   "AUDIT_DLQ_MAX_AGE_DAYS",
			Message: fmt.Sprintf("must be <= %d", domain.MaxAuditRetentionDays),
		}
	}
	if cfg.AuditDLQMaxReclaimAttempts < 0 {
		return &domain.ConfigError{Field: "AUDIT_DLQ_MAX_RECLAIM_ATTEMPTS", Message: "must be >= 0 (0 disables the cap)"}
	}
	if cfg.AuditSIEMEndpoint != "" && cfg.AuditSIEMAuthToken == "" {
		return &domain.ConfigError{Field: "AUDIT_SIEM_AUTH_TOKEN", Message: "is required when AUDIT_SIEM_ENDPOINT is set"}
	}
	// Reject userinfo (https://user:password@host/...) in the SIEM
	// endpoint. Sanitization strips it before logging but configuring
	// it in the first place is a footgun: the credential lives in the
	// process environment in plaintext and every operator who can read
	// the config sees it. Require the Authorization Bearer token path.
	if cfg.AuditSIEMEndpoint != "" {
		u, err := url.Parse(cfg.AuditSIEMEndpoint)
		if err != nil {
			return &domain.ConfigError{Field: "AUDIT_SIEM_ENDPOINT", Message: fmt.Sprintf("unparseable URL: %v", err)}
		}
		if u.User != nil {
			return &domain.ConfigError{
				Field:   "AUDIT_SIEM_ENDPOINT",
				Message: "must not contain userinfo (user:password@host); use AUDIT_SIEM_AUTH_TOKEN for credentials",
			}
		}
	}
	return nil
}

// validateOperatorAlertConfig keeps the alert, and the secret such a URL
// carries, off plaintext connections outside development.
func validateOperatorAlertConfig(cfg *Config) error {
	if cfg.OperatorAlertWebhookURL == "" {
		return nil
	}
	refuse := func(why string) error {
		return &domain.ConfigError{Field: "OPERATOR_ALERT_WEBHOOK_URL", Message: why}
	}
	u, err := url.Parse(cfg.OperatorAlertWebhookURL)
	switch {
	case err != nil || u.Host == "":
		return refuse("must be an absolute URL")
	case u.User != nil:
		return refuse("must not contain userinfo (user:password@host)")
	case u.Scheme == schemeHTTPS:
		return nil
	case u.Scheme == schemeHTTP && IsRelaxedDeploymentEnvironment(cfg.DeploymentEnvironment):
		return nil
	default:
		return refuse("must use https")
	}
}

// validateEmailConfig refuses a Resend key with no from address. There is no
// default sender: a default would send as a domain the operator does not own.
func validateEmailConfig(cfg *Config) error {
	from := strings.Trim(cfg.ResendFromEmail, asciiSpace)
	if cfg.ResendAPIKey != "" && from == "" {
		return &domain.ConfigError{Field: "RESEND_FROM_EMAIL", Message: "is required when RESEND_API_KEY is set"}
	}
	if from != "" && !isFromAddress(from) {
		return &domain.ConfigError{
			Field:   "RESEND_FROM_EMAIL",
			Message: "must be an address like noreply@example.com or Name <noreply@example.com>",
		}
	}
	return nil
}

// The form of RESEND_FROM_EMAIL: a bare addr-spec, alone or in angle brackets
// after an optional display name. Both parts of the address are dot-atoms of
// RFC 5322 (with the UTF-8 of RFC 6532) and the domain has a dot. The display
// name is words or quoted strings; comments, quoted local parts and domain
// literals are refused. It is a subset of what net/mail.ParseAddress reads.
// Only ASCII whitespace around the value is trimmed, and a control or format
// character anywhere refuses it: Go and JavaScript disagree on which of those a
// trim removes, and none of them can be seen.
//
// The dashboard checks the same setting with the same rule
// (apps/app/src/lib/resend.server.ts), and both are tested against
// testdata/from_addresses.json.
const (
	asciiSpace  = " \t\n\v\f\r"
	fromAtext   = "(?:[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]|[^\\x00-\\x7F\\p{Z}])"
	fromQuoted  = `"(?:[ \t!#-\[\]-~]|[^\x00-\x7F]|\\[ \t!-~])*"`
	fromName    = "(?:" + fromQuoted + "|" + fromAtext + "|[. \t\\p{Zs}])*"
	fromLabel   = fromAtext + "+"
	fromAddress = fromLabel + `(?:\.` + fromLabel + `)*@` + fromLabel + `(?:\.` + fromLabel + `)+`
)

var fromPattern = regexp.MustCompile("^(?:" + fromAddress + "|" + fromName + "<" + fromAddress + ">)$") //nolint:gocritic // the ranges are the printable ASCII the From header allows

// isFromAddress reports whether from, already trimmed, is a usable from address.
func isFromAddress(from string) bool {
	return utf8.ValidString(from) && !strings.ContainsFunc(from, isInvisible) && fromPattern.MatchString(from)
}

// isInvisible reports a control or format character (the byte order mark, NEL,
// zero width characters) or a Unicode line or paragraph separator. A tab is
// ordinary whitespace.
func isInvisible(r rune) bool {
	return r != '\t' && unicode.In(r, unicode.Cc, unicode.Cf, unicode.Zl, unicode.Zp)
}

func validateWorkerStreamConfig(cfg *Config) error {
	if cfg.WorkerDBSyncInterval <= cfg.HeartbeatInterval {
		return &domain.ConfigError{
			Field:   envWorkerDBSyncInterval,
			Message: fmt.Sprintf("must be > HEARTBEAT_INTERVAL (%v), got %v", cfg.HeartbeatInterval, cfg.WorkerDBSyncInterval),
		}
	}
	if cfg.WorkerDBSyncInterval >= cfg.StaleThreshold {
		return &domain.ConfigError{
			Field:   envWorkerDBSyncInterval,
			Message: fmt.Sprintf("must be < STALE_THRESHOLD (%v), got %v", cfg.StaleThreshold, cfg.WorkerDBSyncInterval),
		}
	}
	if cfg.WorkerDisconnectAckTimeout <= 0 {
		return &domain.ConfigError{Field: "WORKER_DISCONNECT_ACK_TIMEOUT", Message: mustBePositive}
	}
	if cfg.GRPCPubsubStartupTimeout <= 0 {
		return &domain.ConfigError{Field: "GRPC_PUBSUB_STARTUP_TIMEOUT", Message: mustBePositive}
	}

	return nil
}

func validateProfilingConfig(cfg *Config) error {
	if cfg.ProfilingSecret != "" && len(cfg.ProfilingSecret) < 16 {
		return &domain.ConfigError{Field: "STRAIT_PROFILING_SECRET", Message: "must be at least 16 characters"}
	}
	if bad := firstInvalidCIDREntry(cfg.ProfilingAllowedCIDRs); bad != "" {
		return &domain.ConfigError{Field: "STRAIT_PROFILING_ALLOWED_CIDRS", Message: fmt.Sprintf("contains invalid CIDR/IP entry %q", bad)}
	}
	if cfg.ProfilingEnabled && !cfg.ProfilingAPIEnabled && !cfg.ProfilingManagementEnabled {
		return &domain.ConfigError{Field: "STRAIT_PROFILING_ENABLED", Message: "requires at least one profiling listener"}
	}
	if cfg.ProfilingManagementEnabled && (cfg.ProfilingManagementPort <= 0 || cfg.ProfilingManagementPort > 65535) {
		return &domain.ConfigError{Field: "STRAIT_PROFILING_MANAGEMENT_PORT", Message: mustBePort}
	}
	if cfg.ProfilingMutexFraction < 0 {
		return &domain.ConfigError{Field: "STRAIT_PROFILING_MUTEX_FRACTION", Message: mustBeNonNegative}
	}
	if cfg.ProfilingBlockRate < 0 {
		return &domain.ConfigError{Field: "STRAIT_PROFILING_BLOCK_RATE", Message: mustBeNonNegative}
	}
	return nil
}

func parseCSVEnv(key string) []string {
	raw := strings.TrimSpace(os.Getenv(key))
	if raw == "" {
		return []string{}
	}

	parts := strings.Split(raw, ",")
	values := make([]string, 0, len(parts))
	for _, part := range parts {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			values = append(values, trimmed)
		}
	}

	return values
}

func firstInvalidCIDREntry(entries []string) string {
	for _, raw := range entries {
		entry := strings.TrimSpace(raw)
		if entry == "" {
			continue
		}
		if _, _, err := net.ParseCIDR(entry); err == nil {
			continue
		}
		if net.ParseIP(entry) != nil {
			continue
		}
		return entry
	}
	return ""
}
