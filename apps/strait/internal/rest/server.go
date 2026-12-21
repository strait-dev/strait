package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	scalar "github.com/MarceloPetrucio/go-scalar-api-reference"
	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"
	"github.com/leonardomso/tick"
	"github.com/leonardomso/tick/pool"
	"github.com/redis/go-redis/v9"
	"github.com/samber/lo"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"strait/internal/access"
	straitcache "strait/internal/cache"
	"strait/internal/clickhouse"
	"strait/internal/config"
	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/health"
	"strait/internal/httputil"
	"strait/internal/pubsub"
	"strait/internal/queue"
	"strait/internal/ratelimit"
	"strait/internal/store"
	"strait/internal/telemetry"
	"strait/internal/workflows"
	"strait/schemas"
)

// ProjectContextSetter changes which rows row level security shows the current
// transaction: one project's, or, for a caller allowed over several, every
// project's.
type ProjectContextSetter interface {
	SetProjectContext(ctx context.Context, projectID string) error
	EnterPlatformScope(ctx context.Context) error
}

// APIStore is every store operation the API handlers use, as one value: what
// ServerDeps takes and what a transaction hands out. It declares no method of its
// own. A handler reaches the store through the accessor of the one area it uses.
//
//go:generate moq -stub -out mock_apistore_test.go -pkg rest . APIStore
type APIStore interface {
	// Jobs.
	JobStore
	JobGroupStore
	EnvironmentStore
	JobSecretStore
	JobDependencyStore
	RowEditStore

	// Runs. activeRunMutationStore is the fenced half an SDK call uses.
	RunStore
	AnyRunStore
	RunIntakeStore
	DeadLetterStore
	RunDataStore
	BatchOperationStore
	IdempotencyStore
	activeRunMutationStore

	// Pipelines.
	PipelineStore
	PipelineRunStore
	PipelineCanaryStore

	// Events.
	EventTriggerStore
	EventSourceStore

	// Webhooks, notifications and log drains.
	WebhookDeliveryStore
	WebhookSubscriptionStore
	DeliveryControlStore
	NotificationChannelStore
	LogDrainStore

	// Access and keys.
	APIKeyStore
	SupportGrantStore
	DeviceCodeStore
	OIDCMappingStore
	SessionStore
	MembershipStore
	RoleStore
	PolicyStore
	OrgReadStore
	ResourceCountStore

	// Audit and export.
	AuditStore
	AuditDeadletterStore
	ExportStore

	// Projects, workers and deployments.
	ProjectStore
	OrgMemberStore
	WorkerStore
	DeploymentStore
	ProjectConfigStore

	// Stats.
	RunStatsStore
}

// ActorSyncer lazily persists actor profile information from request headers.
type ActorSyncer interface {
	UpsertKnownActor(ctx context.Context, id, email, name string) error
}

// PipelineCallback is called after a run reaches a terminal state via SDK or cancel.
type PipelineCallback interface {
	OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error
	OnEventReceived(ctx context.Context, trigger *domain.EventTrigger) error
	OnStepFailed(ctx context.Context, pipelineRunID string, stepRunID string)
	UndoPipelineRun(ctx context.Context, pipelineRunID string) (*domain.PipelineRun, error)
	SkipStep(ctx context.Context, pipelineRunID, stepRef, reason, actor string) error
	ForceCompleteStep(ctx context.Context, pipelineRunID, stepRef string, result json.RawMessage) error
}

type PipelineTrigger interface {
	TriggerPipeline(
		ctx context.Context,
		pipelineID, projectID string,
		payload json.RawMessage,
		triggeredBy string,
		stepOverrides []domain.StepOverride,
		extraTags map[string]string,
	) (*domain.PipelineRun, error)
	// TriggerAskedPipeline starts the pipeline its caller has read, for who asked (events.Asked).
	TriggerAskedPipeline(
		ctx context.Context,
		wf *domain.Pipeline,
		projectID string,
		payload json.RawMessage,
		triggeredBy string,
		stepOverrides []domain.StepOverride,
		extraTags map[string]string,
		asked json.RawMessage,
	) (*domain.PipelineRun, error)
}

const (
	defaultPageLimit = 50
	maxPageLimit     = 100
)

// ErrorResponse is the canonical error envelope returned by every API
// endpoint. The OpenAPI spec is generated from this exact shape -- see
// huma_error.go for the Huma override that wires it in.
type ErrorResponse struct {
	Error     *APIError `json:"error" doc:"Structured error payload"`
	RequestID string    `json:"request_id,omitempty" doc:"Server-assigned request identifier; useful for support and log correlation"`
}

// APIError describes a single error with a machine-readable code, a
// human-readable message, and optional supplemental detail strings.
type APIError struct {
	Code string `json:"code" enum:"bad_request,authentication_required,forbidden,not_found,conflict,invalid_run_status,not_supported_for_kind,gone,length_required,payload_too_large,validation_failed,rate_limited,limit_exceeded,enqueue_throttled,internal_error,not_implemented,service_unavailable,service_degraded,method_not_allowed,gateway_timeout,analytics_not_configured,analytics_unavailable,analytics_timeout,code_version_conflict,url_not_allowed,too_large,upgrade_required,server_older,claim_lost,code_changed,too_many_steps,run_ended,value_missing,unsupported_step_type,run_cost_cap_exceeded,result_schema_validation_failed,environment_not_found,ssrf_blocked,endpoint_unreachable,describe_signature_invalid,describe_invalid,signing_secret_required" doc:"Canonical Strait error code"`

	// Field names the request field a refusal is about, when it is about one.
	Field string `json:"field,omitempty" doc:"The field of the request the error is about, when it is about one"`

	Message string   `json:"message" doc:"Human-readable error message"`
	Details []string `json:"details,omitempty" doc:"Optional supplemental error details (e.g. per-field validation messages)"`

	// The fields below are set only on a limit_exceeded error.
	Kind    string     `json:"kind,omitempty" doc:"The limit that was reached, such as runs_per_month or jobs"`
	Limit   *int64     `json:"limit,omitempty" doc:"The configured limit"`
	Current *int64     `json:"current,omitempty" doc:"The amount used when the call was refused"`
	ResetAt *time.Time `json:"reset_at,omitempty" doc:"When the limit window resets. Absent for a counted resource, which has no period"`

	// The fields below are set only on an invalid_run_status error.
	RunStatus string `json:"run_status,omitempty" doc:"The status the run has"`
	Operation string `json:"operation,omitempty" doc:"The operation that the status of the run refuses"`

	ReplayRunID string `json:"replay_run_id,omitempty" doc:"Set when a dead letter is replayed a second time: the run that replayed it"`
}

// Canonical error codes. Each maps 1:1 to a default HTTP status via
// defaultErrorCode -- see also the OpenAPI enum on APIError.Code.
const (
	ErrorCodeBadRequest             = "bad_request"
	ErrorCodeAuthenticationRequired = "authentication_required"
	ErrorCodeForbidden              = "forbidden"
	ErrorCodeNotFound               = "not_found"
	ErrorCodeConflict               = "conflict"
	ErrorCodeInvalidRunStatus       = "invalid_run_status"
	ErrorCodeNotSupportedForKind    = "not_supported_for_kind"
	ErrorCodeGone                   = "gone"
	ErrorCodeLengthRequired         = "length_required"
	ErrorCodePayloadTooLarge        = "payload_too_large"
	ErrorCodeValidationFailed       = "validation_failed"
	ErrorCodeRateLimited            = "rate_limited"
	ErrorCodeLimitExceeded          = "limit_exceeded"
	ErrorCodeEnqueueThrottled       = "enqueue_throttled"
	ErrorCodeInternalError          = "internal_error"
	ErrorCodeNotImplemented         = "not_implemented"
	ErrorCodeServiceUnavailable     = "service_unavailable"
	ErrorCodeServiceDegraded        = "service_degraded"
	ErrorCodeMethodNotAllowed       = "method_not_allowed"
	ErrorCodeGatewayTimeout         = "gateway_timeout"
	ErrorCodeAnalyticsNotConfigured = "analytics_not_configured"
	ErrorCodeAnalyticsUnavailable   = "analytics_unavailable"
	ErrorCodeAnalyticsTimeout       = "analytics_timeout"
)

type Server struct {
	router         chi.Router
	store          APIStore
	analyticsStore AnalyticsStore
	queue          queue.Queue
	// enqueueAdmitter takes a project's enqueue token before the request
	// transaction begins. Nil when the queue has no token bucket.
	enqueueAdmitter enqueueAdmitter
	// leasePreparer tops a project's rate limit lease up before a pipeline trigger begins its
	// transaction. Nil when the queue has no token bucket.
	leasePreparer leasePreparer
	// enqueueReserver takes the tokens of a bulk trigger before the request begins its
	// transaction.
	enqueueReserver   enqueueReserver
	enqueueAdmissions metric.Int64Counter
	pubsub            pubsub.Publisher
	config            *config.Config
	metrics           *telemetry.Metrics
	metricsHandler    http.Handler
	healthSampler     *health.Sampler
	streamsDone       chan struct{}
	// streamKeyEvery replaces how often a stream reads its API key again, in tests.
	streamKeyEvery      time.Duration
	endStreamsOnce      sync.Once
	pipelineCallback    PipelineCallback
	pipelineEngine      PipelineTrigger
	txPool              store.TxBeginner
	workflowSteps       WorkflowStepRoutes
	runControls         RunControls
	values              RunValues
	largeTriggers       largeTriggerSlots
	actorSyncer         ActorSyncer
	actorSyncs          store.Cooldown
	validate            *validator.Validate
	maxRequestBodySize  int64
	analyticsDB         store.DBTX
	ignoredReadFailures metric.Int64Counter
	dbGates             poolGates
	permCache           *permissionCache
	quotaCache          *quotaCache
	apiKeyCache         *apiKeyCache
	apiJobCache         *apiJobCache
	pipelineEstimates   *pipelineEstimates
	jobDependencyCache  *jobDependencyCache
	projectStates       *projectStateCache
	cacheBus            *straitcache.Bus
	workerJobBarrier    *straitcache.Tier[string, struct{}]
	oidcVerifier        *oidcVerifier
	sessions            *access.SessionVerifier
	bgPool              *pool.Pool // bounded pool for fire-and-forget background tasks (API key touch, actor sync)
	taskHook            *tick.Hook
	runInTx             func(ctx context.Context, fn func(s APIStore) error) error
	rateLimiter         *ratelimit.RedisRateLimiter
	authLimiter         *ratelimit.AuthLimiter
	encryptor           Encryptor
	approvals           ApprovalService
	workflows           *workflows.Service
	projectLimit        ProjectCreateLimit
	costService         CostService
	budgetService       BudgetService
	usageReader         UsageReader
	runAdmission        queue.RunAdmission
	resourceLimit       ResourceLimit
	eventStoreLimit     EventStoreLimit
	retentionLimit      RetentionLimit
	anomalyService      AnomalyService
	priorityLimit       DispatchPriorityLimit
	chExporter          *clickhouse.Exporter
	version             string
	startedAt           time.Time
	authClock           func() time.Time
	successLogCounter   atomic.Uint64
	openAPI             openAPISpecs

	// trustedProxies is the parsed CIDR list of reverse proxies whose
	// X-Forwarded-For header is trusted for client IP attribution. Empty
	// means XFF is ignored entirely (fail-safe default).
	trustedProxies []net.IPNet

	// logDrainAllow lists the private destinations a log drain endpoint may
	// name (LOG_DRAIN_ALLOWED_PRIVATE_HOSTS). Nil refuses every one. It applies
	// to log drains only.
	logDrainAllow *httputil.PrivateAllowlist

	// profilingAllowedCIDRs is an optional allowlist for /debug/pprof.
	// Empty means any authenticated caller may access pprof.
	profilingAllowedCIDRs []net.IPNet

	// sseConns limits the open event streams.
	sseConns sseConnections

	// The audit group committer for hot-path handlers (job trigger, bulk
	// trigger). A single goroutine reads from auditAsyncCh and appends what waits
	// there to the Record in batches, preserving HMAC chain ordering.
	//
	// drainCtx is a long-lived context that scopes every append the committer
	// issues. stopAuditAsyncDrain closes the channel, waits for the committer to
	// finish what is queued, then calls drainCancel to terminate any straggling
	// DB call still in flight, which bounds total shutdown time.
	auditAsyncCh       chan *domain.AuditEvent
	auditAsyncDone     chan struct{}
	auditAsyncMu       sync.RWMutex
	auditAsyncStopOnce sync.Once
	auditAsyncStopped  bool
	// auditAsyncSenders counts the emitters handing an event to the committer.
	auditAsyncSenders sync.WaitGroup
	// auditAsyncTasks holds the committer and, at a shutdown, the task that closes the
	// queue once the senders are done. It is never canceled: the committer ends with its
	// queue. auditAsyncDone closes first, so a shutdown can wait for it with a limit.
	auditAsyncTasks *tick.Scope
	// auditAsyncWaiters maps a queued event to the channel closed once it is
	// written, for the emitters that wait under backpressure.
	auditAsyncWaiters sync.Map
	// auditSpillDeadline is set when a shutdown cancels the drain.
	auditSpillDeadline   time.Time
	auditAsyncBufferSize int // 0 means use the package-level constant default
	// auditAsyncLinger is how long the audit drainer waits for more events when its
	// batch is small; zero waits for nothing.
	auditAsyncLinger time.Duration
	drainCtx         context.Context //nolint:containedctx // The life of the audit drainer goroutine; Close cancels it.
	drainCancel      context.CancelFunc
}

// Encryptor encrypts and decrypts byte slices (used for event source signature secrets).
type Encryptor interface {
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(ciphertext []byte) ([]byte, error)
}

// ServerDeps holds all dependencies required to construct a Server.
type ServerDeps struct {
	Config           *config.Config
	Store            APIStore
	AnalyticsStore   AnalyticsStore // Optional: ClickHouse-backed analytics queries.
	Queue            queue.Queue
	PubSub           pubsub.Publisher
	MetricsHandler   http.Handler
	HealthRegistry   *health.Registry
	PipelineCallback PipelineCallback
	PipelineEngine   PipelineTrigger
	Metrics          *telemetry.Metrics
	TxPool           store.TxBeginner // Optional: enables transactional event trigger sends.
	ActorSyncer      ActorSyncer
	TaskHook         *tick.Hook  // Optional: gets the failures of background tasks. Without it they are only logged.
	PoolStatter      PoolStatter // Optional: the API pool, enables DB pool backpressure middleware.
	// TriggerPoolStatter and AnalyticsPoolStatter are the pools that triggers and
	// analytics reads run on. Nil admits those requests with the API pool's.
	TriggerPoolStatter   PoolStatter
	AnalyticsPoolStatter PoolStatter
	// AnalyticsDB, when set, is the pool /v2/analytics reads run on.
	AnalyticsDB          store.DBTX
	RedisClient          *redis.Client         // Required in production startup; enables rate limiting.
	CacheBus             *straitcache.Bus      // Optional: enables cross-replica cache update/invalidation publishing.
	CacheRegistry        *straitcache.Registry // Optional: registers API cache namespaces for cachebus fanout.
	Encryptor            Encryptor             // Optional: enables event source signature encryption.
	ProjectLimit         ProjectCreateLimit    // Optional: limit seam consulted before a project is created.
	CostService          CostService           // Optional: run cost history and exports.
	Values               RunValues             // Optional: object storage for large payloads and results. Without it they are refused.
	BudgetService        BudgetService         // Optional: cost budgets and held runs.
	UsageReader          UsageReader           // Optional: per-project usage meters and limit standing.
	ResourceLimit        ResourceLimit         // Optional: limit seam consulted before a counted resource is created.
	RetentionLimit       RetentionLimit        // Optional: configured retention a project setting cannot exceed.
	RunAdmission         queue.RunAdmission    // Optional: meters a run the API stores without the queue (a run waiting on dependencies).
	Approvals            ApprovalService       // Optional: approvals, their routes and settings. Without it those routes answer 503.
	Workflows            *workflows.Service    // Optional: code-first workflows. Without it their routes answer 503.
	AnomalyService       AnomalyService        // Optional: cost spike detection and thresholds.
	PriorityLimit        DispatchPriorityLimit // Optional: limit seam consulted for non-zero dispatch priorities.
	CHExporter           *clickhouse.Exporter  // Optional: enables ClickHouse analytics export from API handlers.
	Version              string                // Build version (injected via ldflags).
	AuditAsyncBufferSize int                   // Optional: overrides the audit async channel capacity (default 16384, minimum 256).
	AuditAsyncLinger     time.Duration         // Optional: how long the audit drainer waits for more events when its batch is small (default 20ms, negative for none).
	// LogDrainAllowlist is LOG_DRAIN_ALLOWED_PRIVATE_HOSTS, parsed once at
	// startup: the private destinations a log drain endpoint may name. Nil
	// refuses every one. It applies to log drains only.
	LogDrainAllowlist *httputil.PrivateAllowlist
}

// PoolStatter provides connection pool statistics for backpressure.
type PoolStatter interface {
	AcquiredConns() int32
	MaxConns() int32
	EmptyAcquireCount() int64
	EmptyAcquireWaitTime() time.Duration
}

// PoolBackpressureStats is a single consistent pool-stat snapshot used by the
// admission-control hot path.
type PoolBackpressureStats struct {
	AcquiredConns int32
	// TotalConns is how many connections are open or being opened, or zero when the pool does not
	// tell. A pool below MaxConns opens another one rather than keep a caller waiting for it.
	TotalConns           int32
	MaxConns             int32
	EmptyAcquireCount    int64
	EmptyAcquireWaitTime time.Duration
}

// PoolBackpressureSnapshotter lets real pool adapters expose all backpressure
// fields from one Stat() call. PoolStatter remains for lightweight tests and
// adapters that do not have a native snapshot API.
type PoolBackpressureSnapshotter interface {
	BackpressureStats() PoolBackpressureStats
}

const (
	defaultMaxRequestBodyBytes = 1 << 20
	// backgroundWorkers is the size of the server's pool for work that
	// outlives its request.
	backgroundWorkers = 4
	// backgroundQueueSize bounds the tasks waiting for those workers. A busy
	// or slow database must not let fire-and-forget work grow without limit.
	backgroundQueueSize = 1024
	// backgroundDrainTimeout bounds Close waiting for queued background work.
	backgroundDrainTimeout = 5 * time.Second
	// minAuditAsyncBufferSize is the smallest configured audit buffer used.
	minAuditAsyncBufferSize = 256
	defaultPermCacheTTL     = 30 * time.Second
	defaultQuotaCacheTTL    = 60 * time.Second
)

// NewServer creates a new HTTP API server with the given dependencies.
//
//nolint:maintidx // It copies each dependency into the server once; its length is its list of fields.
func NewServer(deps ServerDeps) *Server {
	maxBody := deps.Config.MaxRequestBodySize
	if maxBody <= 0 {
		maxBody = defaultMaxRequestBodyBytes
	}

	srv := &Server{
		streamsDone:        make(chan struct{}),
		store:              deps.Store,
		analyticsStore:     deps.AnalyticsStore,
		logDrainAllow:      deps.LogDrainAllowlist,
		queue:              deps.Queue,
		pubsub:             deps.PubSub,
		config:             deps.Config,
		metrics:            deps.Metrics,
		metricsHandler:     deps.MetricsHandler,
		pipelineCallback:   deps.PipelineCallback,
		pipelineEngine:     deps.PipelineEngine,
		txPool:             deps.TxPool,
		values:             valuesOr(deps.Values),
		actorSyncer:        deps.ActorSyncer,
		validate:           newRequestValidator(),
		maxRequestBodySize: maxBody,
		analyticsDB:        deps.AnalyticsDB,
		cacheBus:           deps.CacheBus,
		workerJobBarrier:   newWorkerJobBarrier(workerJobBarrierTTL(deps.Config), deps.RedisClient),
		oidcVerifier:       oidcVerifierOrDisabled(deps.Config),
		sessions:           newSessionVerifier(deps.Config),
		bgPool:             pool.New("api-background", pool.Policy{Workers: backgroundWorkers, Queue: backgroundQueueSize}),
		taskHook:           deps.TaskHook,
		rateLimiter:        ratelimit.NewRedisRateLimiter(deps.RedisClient, deps.RedisClient != nil),
		authLimiter:        ratelimit.NewAuthLimiter(deps.RedisClient, deps.RedisClient != nil),
		encryptor:          deps.Encryptor,
		approvals:          deps.Approvals,
		workflows:          deps.Workflows,
		chExporter:         deps.CHExporter,
		version:            deps.Version,
		startedAt:          time.Now(),
	}
	srv.actorSyncs.SetWindow(actorSyncCooldown)

	srv.initCaches(deps)
	srv.setUsageDeps(deps)

	// The instrument is a no-op when it cannot be made.
	srv.ignoredReadFailures, _ = otel.Meter("strait").Int64Counter("strait_api_ignored_read_failures_total",
		metric.WithDescription("Reads refused because a statement failed and the handler still reported success"))
	srv.setQueueHooks(deps.Queue)

	srv.initProjectStates(deps.CacheRegistry)

	srv.setNetworkAllowlists(deps.Config)

	srv.runInTx = srv.txRunner(deps)

	srv.setAuditAsync(deps)

	srv.startSamplers(deps)

	srv.router = srv.routes()
	srv.startAuditAsyncDrain()
	return srv
}

// oidcVerifierOrDisabled turns OIDC authentication off when it cannot be set
// up.
func oidcVerifierOrDisabled(cfg *config.Config) *oidcVerifier {
	verifier, err := newOIDCVerifier(cfg)
	if err != nil {
		slog.Warn("failed to initialize OIDC verifier; disabling OIDC auth", fieldError, err)
		return &oidcVerifier{enabled: false}
	}
	return verifier
}

type dbBackpressureReason string

const (
	dbBackpressureReasonNone        dbBackpressureReason = ""
	dbBackpressureReasonOccupancy   dbBackpressureReason = "occupancy"
	dbBackpressureReasonAcquireWait dbBackpressureReason = "acquire_wait"
)

func poolBackpressureStats(ps PoolStatter) PoolBackpressureStats {
	if ps == nil {
		return PoolBackpressureStats{}
	}
	if snapshotter, ok := ps.(PoolBackpressureSnapshotter); ok {
		return snapshotter.BackpressureStats()
	}
	return PoolBackpressureStats{
		AcquiredConns:        ps.AcquiredConns(),
		MaxConns:             ps.MaxConns(),
		EmptyAcquireCount:    ps.EmptyAcquireCount(),
		EmptyAcquireWaitTime: ps.EmptyAcquireWaitTime(),
	}
}

func permCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.PermissionCacheTTL > 0 {
		return cfg.PermissionCacheTTL
	}
	return defaultPermCacheTTL
}

func quotaCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil && cfg.ProjectQuotaCacheTTL > 0 {
		return cfg.ProjectQuotaCacheTTL
	}
	return defaultQuotaCacheTTL
}

func apiKeyCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil {
		return cfg.APIKeyCacheTTL
	}
	return time.Minute
}

func jobDepsCacheTTL(cfg *config.Config) time.Duration {
	if cfg != nil {
		return cfg.JobDepsCacheTTL
	}
	return defaultJobCacheTTL
}

// EndStreams tells every open SSE handler to return. A shutdown calls it first,
// so that http.Server.Shutdown, which waits for open requests, is not held up by
// streams that never end on their own.
func (s *Server) EndStreams() {
	s.endStreams()
}

// Close releases resources held by the server (e.g. background goroutines).
// Call it when shutting down, after http.Server.Shutdown has returned: requests
// still running emit audit entries and use the caches and the background pool
// that Close stops.
func (s *Server) Close() {
	s.endStreams()
	if s.permCache != nil {
		s.permCache.Stop()
	}
	if s.quotaCache != nil {
		s.quotaCache.Stop()
	}
	if s.apiKeyCache != nil {
		s.apiKeyCache.Stop()
	}
	if s.apiJobCache != nil {
		s.apiJobCache.Stop()
	}
	if s.jobDependencyCache != nil {
		s.jobDependencyCache.Stop()
	}
	if s.workerJobBarrier != nil {
		s.workerJobBarrier.Stop()
	}
	if s.pipelineEstimates != nil {
		s.pipelineEstimates.close()
	}
	s.dbGates.stop()
	if s.healthSampler != nil {
		s.healthSampler.Stop()
	}
	if s.bgPool != nil {
		drainCtx, cancel := context.WithTimeout(context.Background(), backgroundDrainTimeout)
		defer cancel()
		if err := s.bgPool.Drain(drainCtx); err != nil {
			slog.Error("background tasks of the api did not end", fieldError, err)
		}
	}
	s.oidcVerifier.close()
	if s.sessions != nil {
		s.sessions.Keys.Close()
	}
	s.stopAuditAsyncDrain()
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.router.ServeHTTP(w, r)
}

// taskContext is the context of what the server runs outside a request. It never
// ends: Close stops the work in its order, after the requests that use it.
func (s *Server) taskContext() context.Context {
	return tick.WithHook(context.Background(), s.taskHook)
}

// runInBackground runs fn on the background pool, off the request path. It never
// waits: when the bounded queue is full, fn is refused and logged. After Close
// it drops fn, which no request needs.
//
//nolint:contextcheck,nolintlint // the task outlives the request that starts it.
func (s *Server) runInBackground(task string, fn func()) {
	_, err := s.bgPool.TryGo(s.taskContext(), func(context.Context) (tick.None, error) {
		telemetry.RunRecovered(task, fn)
		return tick.None{}, nil
	})
	if err != nil {
		slog.Warn("background task refused", "task", task, fieldError, err)
	}
}

func (s *Server) initCaches(deps ServerDeps) {
	cacheDeps := apiCacheDeps{
		Redis:    deps.RedisClient,
		Bus:      deps.CacheBus,
		Registry: deps.CacheRegistry,
	}
	var apiJobLoader func(context.Context, string) (*domain.Job, error)
	if deps.Store != nil {
		apiJobLoader = deps.Store.GetJob
	}
	s.permCache = newPermissionCache(permCacheTTL(deps.Config), cacheDeps)
	s.quotaCache = newQuotaCache(quotaCacheTTL(deps.Config), func(ctx context.Context, projectID string) (*store.ProjectQuota, error) {
		scope, err := store.NewProjectScope(projectID)
		if err != nil {
			return nil, err
		}
		return deps.Store.GetProjectQuota(ctx, scope)
	}, cacheDeps)
	s.apiKeyCache = newAPIKeyCache(apiKeyCacheTTL(deps.Config), cacheDeps)
	s.apiJobCache = newAPIJobCache(apiJobCacheTTL(deps.Config), apiJobLoader, cacheDeps)
	s.pipelineEstimates = newPipelineEstimates()
	s.jobDependencyCache = newJobDependencyCache(jobDepsCacheTTL(deps.Config), cacheDeps)
}

func (s *Server) setUsageDeps(deps ServerDeps) {
	s.projectLimit = deps.ProjectLimit
	s.costService = deps.CostService
	s.budgetService = deps.BudgetService
	s.usageReader = deps.UsageReader
	s.runAdmission = deps.RunAdmission
	s.resourceLimit = deps.ResourceLimit
	// The stored_events limit comes with the resource limits: usage.Service is both.
	if limit, ok := deps.ResourceLimit.(EventStoreLimit); ok {
		s.eventStoreLimit = limit
	}
	s.retentionLimit = deps.RetentionLimit
	s.anomalyService = deps.AnomalyService
	s.priorityLimit = deps.PriorityLimit
}

// setQueueHooks takes the optional steps a queue offers around an enqueue.
func (s *Server) setQueueHooks(q any) {
	if preparer, ok := q.(leasePreparer); ok {
		s.leasePreparer = preparer
	}
	if reserver, ok := q.(enqueueReserver); ok {
		s.enqueueReserver = reserver
	}
	if admitter, ok := q.(enqueueAdmitter); ok {
		s.enqueueAdmitter = admitter
		s.enqueueAdmissions, _ = otel.Meter("strait").Int64Counter("strait_api_enqueue_admissions_total",
			metric.WithDescription("Requests for room in the queue of a project, by outcome"))
	}
}

func (s *Server) setNetworkAllowlists(cfg *config.Config) {
	if cfg == nil {
		return
	}
	s.trustedProxies = parseTrustedProxies(cfg.TrustedProxies)
	if len(cfg.TrustedProxies) > 0 && len(s.trustedProxies) == 0 {
		slog.Warn("TRUSTED_PROXIES configured but no valid CIDR/IP entries parsed; X-Forwarded-For will be ignored")
	}
	s.profilingAllowedCIDRs = parseTrustedProxies(cfg.ProfilingAllowedCIDRs)
	if len(cfg.ProfilingAllowedCIDRs) > 0 && len(s.profilingAllowedCIDRs) == 0 {
		slog.Warn("STRAIT_PROFILING_ALLOWED_CIDRS configured but no valid CIDR/IP entries parsed; pprof CIDR allowlist disabled")
	}
}

// txRunner runs a function over a store in one transaction, or directly when
// the server has no pool.
func (s *Server) txRunner(deps ServerDeps) func(context.Context, func(APIStore) error) error {
	if deps.TxPool == nil {
		return func(_ context.Context, fn func(s APIStore) error) error {
			return fn(s.store)
		}
	}
	if configuredStore, ok := deps.Store.(*store.Queries); ok {
		return func(ctx context.Context, fn func(s APIStore) error) error {
			return configuredStore.WithTxQueries(ctx, func(q *store.Queries) error {
				return fn(q)
			})
		}
	}
	return func(ctx context.Context, fn func(s APIStore) error) error {
		return store.WithTx(ctx, deps.TxPool, func(q *store.Queries) error {
			return fn(q)
		})
	}
}

func (s *Server) setAuditAsync(deps ServerDeps) {
	s.auditAsyncBufferSize = deps.AuditAsyncBufferSize
	if s.auditAsyncBufferSize < minAuditAsyncBufferSize {
		s.auditAsyncBufferSize = auditAsyncBufferSize // fallback to constant default
	}
	switch {
	case deps.AuditAsyncLinger > 0:
		s.auditAsyncLinger = deps.AuditAsyncLinger
	case deps.AuditAsyncLinger == 0:
		s.auditAsyncLinger = auditAsyncLinger
	}
}

// startSamplers starts the pool backpressure and health samplers.
func (s *Server) startSamplers(deps ServerDeps) {
	if deps.PoolStatter != nil && !deps.Config.DBBackpressureDisabled {
		s.dbGates = newPoolGates(s.taskContext(), deps)
	}

	if deps.HealthRegistry != nil {
		s.healthSampler = startHealthSampler(s.taskContext(), deps.HealthRegistry, deps.Config)
	}
}

// startHealthSampler starts the samples the health endpoints answer from. The
// caller stops it.
func startHealthSampler(ctx context.Context, registry *health.Registry, cfg *config.Config) *health.Sampler {
	sampler := health.NewSampler(registry, health.SamplerConfig{
		Interval: cfg.HealthSampleInterval,
		Timeout:  cfg.HealthCheckTimeout,
	})
	sampler.Start(ctx)
	return sampler
}

func (s *Server) initProjectStates(registry *straitcache.Registry) {
	s.projectStates = newProjectStateCache(func(ctx context.Context, scope store.ProjectScope) (store.ProjectState, error) {
		return s.projectStore().GetProjectState(ctx, scope)
	})
	s.projectStates.register(registry)
}

// acquireSSEConn attempts to reserve an SSE connection slot for the given project.
// Returns false if either the global or per-project limit would be exceeded.
func (s *Server) acquireSSEConn(projectID string) bool {
	maxGlobal := s.config.SSEMaxConns
	if maxGlobal <= 0 {
		maxGlobal = 5000
	}
	maxProject := s.config.SSEMaxConnsPerProject
	if maxProject <= 0 {
		maxProject = 100
	}

	return s.sseConns.acquire(projectID, maxGlobal, maxProject)
}

// releaseSSEConn releases an SSE connection slot for the given project.
func (s *Server) releaseSSEConn(projectID string) {
	s.sseConns.release(projectID)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	// RFC 8288 Link headers for agent discovery.
	w.Header().Set(
		"Link",
		`</reference/openapi.json>; rel="service-desc", </reference>; rel="service-doc", </.well-known/oauth-protected-resource>; rel="oauth-protected-resource"`,
	)

	resp := map[string]any{
		fieldStatus:       "ok",
		fieldVersion:      s.version,
		"timestamp":       time.Now().UTC().Format(time.RFC3339),
		"api_version":     APIVersion,
		"min_cli_version": MinCLIVersion,
	}

	// Detailed subsystem checks are only exposed to authenticated internal callers.
	// The public endpoint returns a minimal status to prevent infrastructure fingerprinting.
	isInternal, refused := s.internalHealthCaller(w, r)
	if refused {
		return
	}

	// Liveness reads the newest sample and nothing else: a slow or absent
	// dependency must never get the process restarted.
	if s.healthSampler != nil {
		result, sampled := s.healthSampler.Last()

		if sampled && result.Status != health.StatusUp {
			resp[fieldStatus] = string(result.Status)
		}

		if isInternal {
			resp["uptime_seconds"] = int(time.Since(s.startedAt).Seconds())
			subsystems := make(map[string]string)
			for _, c := range result.Components {
				subsystems[c.Name] = string(c.Status)
			}
			resp["subsystems"] = subsystems
		}
	}

	respondJSON(w, http.StatusOK, resp)
}

func (s *Server) handleHealthReady(w http.ResponseWriter, r *http.Request) {
	// Detailed subsystem inventory (db, redis, clickhouse, ...) and per-
	// component status is only exposed to authenticated internal callers.
	// The public endpoint returns a minimal {status} body so an
	// unauthenticated probe cannot fingerprint our infrastructure or
	// learn which dependency is currently degraded.
	isInternal, refused := s.internalHealthCaller(w, r)
	if refused {
		return
	}

	if s.healthSampler == nil {
		respondJSON(w, http.StatusOK, map[string]string{fieldStatus: "ready"})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.healthSampler.Timeout())
	defer cancel()
	result := s.healthSampler.Verdict(ctx)
	if result.Status == health.StatusDown {
		if isInternal {
			respondJSON(w, http.StatusServiceUnavailable, result)
			return
		}
		respondJSON(w, http.StatusServiceUnavailable, map[string]string{fieldStatus: "not_ready"})
		return
	}
	if isInternal {
		respondJSON(w, http.StatusOK, result)
		return
	}
	respondJSON(w, http.StatusOK, map[string]string{fieldStatus: "ready"})
}

// internalHealthCaller authenticates an optional internal-secret health probe.
// A request without a secret stays public and unthrottled so load-balancer
// probes keep working. A wrong secret counts toward the internal-secret lockout
// just like /metrics and pprof, and once locked out the probe is refused.
func (s *Server) internalHealthCaller(w http.ResponseWriter, r *http.Request) (isInternal, refused bool) {
	secret := r.Header.Get("X-Internal-Secret")
	if secret == "" || s.config == nil || s.config.InternalSecret == "" {
		return false, false
	}
	clientIP := clientIPFromRequest(r, s.trustedProxies)
	var check ratelimit.AuthCheck
	if s.authLimiter != nil {
		check = s.authLimiter.CheckScoped(r.Context(), clientIP, ratelimit.AuthScopeInternalSecret)
		if check.Blocked {
			recordAuthDecision(r.Context(), fieldInternalSecret, "throttled")
			recordAuthRateLimitThrottled(r.Context(), fieldInternalSecret)
			w.Header().Set(headerRetryAfter, strconv.Itoa(int(check.RetryAfter.Seconds())))
			respondError(w, r, http.StatusTooManyRequests, ratelimit.BlockedError(check.RetryAfter))
			return false, true
		}
	}
	if !crypto.ConstantTimeEqualString(secret, s.config.InternalSecret) {
		if s.authLimiter != nil {
			s.authLimiter.RecordFailureScoped(r.Context(), clientIP, ratelimit.AuthScopeInternalSecret)
		}
		recordAuthDecision(r.Context(), fieldInternalSecret, fieldFailure)
		return false, false
	}
	if s.authLimiter != nil {
		s.authLimiter.SucceedScoped(r.Context(), clientIP, ratelimit.AuthScopeInternalSecret, check)
	}
	recordAuthDecision(r.Context(), fieldInternalSecret, fieldSuccess)
	return true, false
}

func respondJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", mediaTypeJSON)
	w.WriteHeader(status)
	if data != nil {
		if err := json.NewEncoder(w).Encode(publicAnswer(data)); err != nil {
			http.Error(w, "internal server error", http.StatusInternalServerError)
		}
	}
}

func respondError(w http.ResponseWriter, r *http.Request, status int, errInput any) {
	respondJSON(w, status, ErrorResponse{
		Error:     normalizeAPIError(status, errInput),
		RequestID: requestIDOf(r),
	})
}

// normalizeAPIError coerces any caller-supplied error input into the canonical
// *APIError shape. Bare strings/errors are wrapped using the default code for
// the response status so the wire format is identical for every endpoint.
func normalizeAPIError(status int, errInput any) *APIError {
	switch v := errInput.(type) {
	case APIError:
		return withErrorDefaults(status, v)
	case *APIError:
		if v == nil {
			return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
		}
		return withErrorDefaults(status, *v)
	case error:
		if v == nil {
			return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
		}
		return &APIError{Code: defaultErrorCode(status), Message: v.Error()}
	case string:
		if v == "" {
			return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
		}
		return &APIError{Code: defaultErrorCode(status), Message: v}
	default:
		return &APIError{Code: defaultErrorCode(status), Message: http.StatusText(status)}
	}
}

// withErrorDefaults fills the code and message an error leaves out.
func withErrorDefaults(status int, apiErr APIError) *APIError {
	if apiErr.Code == "" {
		apiErr.Code = defaultErrorCode(status)
	}
	if apiErr.Message == "" {
		apiErr.Message = http.StatusText(status)
	}
	return &apiErr
}

// statusCodes is the code of an error that says no more than its status.
var statusCodes = map[int]string{
	http.StatusBadRequest:            ErrorCodeBadRequest,
	http.StatusUnauthorized:          ErrorCodeAuthenticationRequired,
	http.StatusForbidden:             ErrorCodeForbidden,
	http.StatusNotFound:              ErrorCodeNotFound,
	http.StatusMethodNotAllowed:      ErrorCodeMethodNotAllowed,
	http.StatusConflict:              ErrorCodeConflict,
	http.StatusGone:                  ErrorCodeGone,
	http.StatusLengthRequired:        ErrorCodeLengthRequired,
	http.StatusRequestEntityTooLarge: ErrorCodePayloadTooLarge,
	http.StatusUnprocessableEntity:   ErrorCodeValidationFailed,
	http.StatusTooManyRequests:       ErrorCodeRateLimited,
	http.StatusNotImplemented:        ErrorCodeNotImplemented,
	http.StatusServiceUnavailable:    ErrorCodeServiceUnavailable,
	http.StatusGatewayTimeout:        ErrorCodeGatewayTimeout,
}

func defaultErrorCode(status int) string {
	if code, ok := statusCodes[status]; ok {
		return code
	}
	return ErrorCodeInternalError
}

// outboundGuard is the destination policy of this deployment. Every URL a
// project registers, and every call the API makes to one, is judged by it, so a
// URL a sender would refuse is not stored.
func (s *Server) outboundGuard() httputil.Guard {
	return httputil.AllowPrivate(s.config != nil && s.config.AllowPrivateEndpoints)
}

// logDrainGuard is the deployment guard that, without ALLOW_PRIVATE_ENDPOINTS,
// also lets the destinations of LOG_DRAIN_ALLOWED_PRIVATE_HOSTS through. No
// other endpoint kind sees that list.
func (s *Server) logDrainGuard() httputil.Guard {
	if s.config != nil && s.config.AllowPrivateEndpoints {
		return s.outboundGuard()
	}
	return httputil.Allowing(s.logDrainAllow)
}

// validateURL validates a URL Strait calls later: it must pass the deployment
// guard, and a public destination must use a listed port.
func (s *Server) validateURL(ctx context.Context, rawURL string) error {
	return validateWithPortList(ctx, rawURL, s.outboundGuard())
}

// validateEndpointURL validates a job endpoint (or fallback endpoint) URL using
// the same private/port/SSRF rules as validateURL and, when ENDPOINT_REQUIRE_TLS
// is enabled, additionally requires an https scheme. Job dispatch injects the
// job's decrypted secrets (X-Secret-*) and the run-token JWT (X-Run-Token), so
// operators can mandate TLS for these endpoints the same way WEBHOOK_REQUIRE_TLS
// does for webhook delivery. The knob defaults off, preserving the historical
// http-permitting behavior for self-host/dev topologies.
func (s *Server) validateEndpointURL(ctx context.Context, rawURL string) error {
	if err := validateWithPortList(ctx, rawURL, s.outboundGuard()); err != nil {
		return err
	}
	if s.config != nil && s.config.EndpointRequireTLS {
		u, err := url.Parse(rawURL)
		if err != nil {
			return fmt.Errorf("invalid URL: %w", err)
		}
		if !strings.EqualFold(u.Scheme, "https") {
			return errors.New("url must use https when ENDPOINT_REQUIRE_TLS is enabled")
		}
	}
	return nil
}

// validateLogDrainURL validates the endpoint of a log drain.
func (s *Server) validateLogDrainURL(ctx context.Context, rawURL string) error {
	return validateWithPortList(ctx, rawURL, s.logDrainGuard())
}

// validateURLWithTLS validates a webhook receiver: it must pass the SSRF guard,
// use https when TLS is required, and name a public webhook port unless the
// operator allowlist admits the destination itself.
func (s *Server) validateURLWithTLS(ctx context.Context, rawURL string, requireTLS bool) error {
	viaList, err := validateOutboundURL(ctx, rawURL, s.outboundGuard(), requireTLS)
	if err != nil || viaList {
		return err
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	return httputil.CheckPublicPort(u.Port())
}

// validateWebhookURL validates any URL a webhook-shaped destination registers,
// applying WEBHOOK_REQUIRE_TLS when the operator enabled it.
func (s *Server) validateWebhookURL(ctx context.Context, rawURL string) error {
	requireTLS := s.config != nil && s.config.WebhookRequireTLS
	return s.validateURLWithTLS(ctx, rawURL, requireTLS)
}

func validateWithPortList(ctx context.Context, rawURL string, guard httputil.Guard) error {
	viaList, err := validateOutboundURL(ctx, rawURL, guard, false)
	if err != nil || viaList {
		return err
	}
	u, err := url.Parse(rawURL)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	return httputil.CheckPublicPort(u.Port())
}

// validateOutboundURL checks the shape of rawURL and then asks guard about its
// destination.
func validateOutboundURL(ctx context.Context, rawURL string, guard httputil.Guard, requireTLS bool) (viaList bool, err error) {
	if requireTLS {
		u, err := url.Parse(rawURL)
		if err != nil {
			return false, fmt.Errorf("invalid url: %w", err)
		}
		if u.Scheme != "https" {
			return false, errors.New("url must use https when TLS is required")
		}
	}

	viaList, err = guard.ValidateViaList(ctx, rawURL)
	if err != nil {
		return false, fmt.Errorf("url rejected: %w", err)
	}
	return viaList, nil
}

func (s *Server) handleAPIReference(w http.ResponseWriter, r *http.Request) {
	// Serve Scalar API reference using the cached OpenAPI spec.
	htmlContent, err := scalar.ApiReferenceHTML(&scalar.Options{
		SpecURL:     "/reference/openapi.json",
		SpecContent: "{}",
		PageTitle:   "Strait API",
		DarkMode:    true,
	})
	if err != nil {
		respondServerError(w, r, "failed to generate API reference", err)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	fmt.Fprint(w, htmlContent)
}

func (s *Server) handleOpenAPISpec(w http.ResponseWriter, r *http.Request) {
	s.openAPI.public.serve(w, r)
}

func (s *Server) handleInstanceOpenAPISpec(w http.ResponseWriter, r *http.Request) {
	s.openAPI.instance.serve(w, r)
}

func (d openAPISpec) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", mediaTypeJSON)
	w.Header().Set("Vary", "Accept-Encoding")
	if acceptsGzip(r.Header.Get("Accept-Encoding")) && len(d.gzip) > 0 {
		w.Header().Set("Content-Encoding", "gzip")
		_, _ = w.Write(d.gzip)
		return
	}
	_, _ = w.Write(d.json)
}

func acceptsGzip(acceptEncoding string) bool {
	if acceptEncoding == "" {
		return false
	}
	if acceptEncoding[0] == 'g' {
		if acceptEncoding == "gzip" || strings.HasPrefix(acceptEncoding, "gzip;") {
			return true
		}
	}
	for part := range strings.SplitSeq(acceptEncoding, ",") {
		mt, _, _ := strings.Cut(part, ";")
		if strings.EqualFold(strings.TrimSpace(mt), "gzip") {
			return true
		}
	}
	return false
}

func (s *Server) handleStraitJSONSchema(w http.ResponseWriter, _ *http.Request) {
	// Serve the embedded strait.json schema file. This is the authoritative
	// schema for all SDK project configuration files. Clients (IDEs, SDK CI)
	// fetch this at most once per day.
	w.Header().Set("Content-Type", "application/schema+json")
	w.Header().Set("Cache-Control", "public, max-age=86400")
	_, _ = w.Write(schemas.StraitJSON)
}

// handleOAuthProtectedResource serves RFC 9728 OAuth Protected Resource
// Metadata so API clients can discover how to authenticate with the API.
func (s *Server) handleOAuthProtectedResource(w http.ResponseWriter, _ *http.Request) {
	if !s.config.OIDCEnabled || s.config.OIDCIssuer == "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}

	scopes := append([]string{"openid", fieldProfile, "email", "offline_access"},
		lo.Filter(domain.Permissions(), func(permission string, _ int) bool { return access.MachineScopeAllowed(permission) })...)

	meta := map[string]any{
		"resource":              s.config.ExternalAPIURL,
		"authorization_servers": []string{s.config.OIDCIssuer},
		"scopes_supported":      scopes,
	}

	w.Header().Set("Cache-Control", "public, max-age=3600")
	respondJSON(w, http.StatusOK, meta)
}
