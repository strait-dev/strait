package worker

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/redis/go-redis/v9"

	straitcache "strait/internal/cache"
	"strait/internal/deadletter"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/queue"
	"strait/internal/store"
	"strait/internal/telemetry"
)

// ExecutorConfig holds configuration for the Executor.
type ExecutorConfig struct {
	Pool             *Pool
	Queue            queue.Queue
	Wake             <-chan struct{}
	ConcurrencyLimit ConcurrencyLimitProvider
	Store            ExecutorStore
	TxPool           store.TxBeginner
	HTTPClient       *http.Client
	PollInterval     time.Duration
	// WakePollGap is the least time between two polls that wakes caused. Zero polls on every
	// wake.
	WakePollGap time.Duration
	// WakePollGapMax is the widest the gap grows to while polls claim many runs. At or below
	// WakePollGap the gap does not grow.
	WakePollGapMax    time.Duration
	HeartbeatInterval time.Duration
	Metrics           *telemetry.Metrics
	PipelineCallback  PipelineCallback
	Partitions        []string
	PartitionWeights  string
	// ExecutorHTTPTimeout is the attempt timeout of a job without one of its own. It does not cap the
	// timeout a job asks for.
	ExecutorHTTPTimeout time.Duration
	// ClaimTimeout bounds one claim pass, whose statements the server bounds one by one. It covers a
	// server that stops answering. Zero uses 35 seconds.
	ClaimTimeout               time.Duration
	ExecutorIdleConnTimeout    time.Duration
	AllowPrivateEndpoints      bool
	EndpointRequireTLS         bool
	AdaptiveTimeoutEnabled     bool
	WebhookMaxAttempts         int
	TerminalRetryTimeout       time.Duration
	TerminalRetryInitial       time.Duration
	TerminalRetryMax           time.Duration
	ExecutionTraceMode         string
	MaxDequeueBatchSize        int
	DefaultJobMaxConcurrency   int
	MemoryPressureThresholdPct float64
	JobCacheTTL                time.Duration
	VersionCacheTTL            time.Duration
	RunVersionCacheTTL         time.Duration
	JobHealthCacheTTL          time.Duration
	EndpointGuardCacheTTL      time.Duration

	EndpointHealthSuccessSampleInterval  time.Duration
	EndpointCircuitSuccessSampleInterval time.Duration

	RedisClient    redis.Cmdable
	CacheBus       *straitcache.Bus
	CacheRegistry  *straitcache.Registry
	MaxSnoozeCount int
	JWTSigningKey  string
	ExternalAPIURL string
	DefaultRegion  string
	Mode           string
	Version        string
	// Values keeps large payloads and results. Nil refuses them.
	Values RunValues
	// RunAdmission, when set, is consulted before each run executes; see RunAdmission.
	RunAdmission RunAdmission
	// RunCostRecorder, when set, records the cost of each completed run; see RunCostRecorder.
	RunCostRecorder RunCostRecorder
	DeadLetterCap   *deadletter.Cap // Optional: the cap on terminal dead-letter transitions.
	SecretDecryptor SecretDecryptor // Optional: decrypts encrypted endpoint signing secrets.
	// QueueSnapshotter provides the set of queue names with active workers on
	// this replica. When set, the poll loop performs a second dequeue pass
	// for worker-mode runs filtered to those queues.
	// Typically injected from package workers via the QueueSnapshotter
	// interface to avoid a circular import.
	QueueSnapshotter QueueSnapshotter
	// WorkerDispatcher handles gRPC-based dispatch for ExecutionModeWorker runs.
	// Injected from the gRPC server to avoid a circular import.
	WorkerDispatcher WorkerRunDispatcher
	// DegradedPollInterval is the shortened poll interval used when the
	// queue notifier enters degraded mode (LISTEN disconnected for too long).
	// Zero/negative falls back to 1 second.
	DegradedPollInterval time.Duration
	// Degraded provides a channel that closes when the queue notifier enters
	// degraded mode. The executor re-invokes Degraded() on each recovery to
	// obtain the fresh channel, avoiding stale-channel re-arm. Nil means no
	// degraded-mode support.
	Degraded queue.DegradedNotifier
	// DBCircuitConfig configures the circuit breaker for the
	// dequeue hot path. Zero values fall back to defaults.
	DBCircuitConfig queue.DBCircuitConfig
	// EventChannelSize overrides the default (1024) buffered capacity of the
	// run-lifecycle event channel. Zero/negative values fall back to the
	// default. Values below 16 are clamped to 16.
	EventChannelSize int
	// CompletionWindow is how long a finished run waits for others to be written with it.
	// Zero writes every completion on its own.
	CompletionWindow time.Duration
}

const (
	defaultCircuitFailureThreshold               = dispatch.DefaultCircuitFailureThreshold
	defaultCircuitOpenDuration                   = dispatch.DefaultCircuitOpenDuration
	defaultDegradedPollInterval                  = time.Second
	defaultTerminalRetryTimeout    time.Duration = 2 * time.Minute
	defaultTerminalRetryInitial    time.Duration = 200 * time.Millisecond
	defaultTerminalRetryMax        time.Duration = 2 * time.Second
)

func resolveDegradedPollInterval(d time.Duration) time.Duration {
	if d <= 0 {
		return defaultDegradedPollInterval
	}
	return d
}

func resolveTerminalRetryTimeout(d time.Duration) time.Duration {
	if d < 0 {
		return -1
	}
	if d == 0 {
		return defaultTerminalRetryTimeout
	}
	return d
}

func resolveTerminalRetryBackoff(initial, maxDelay time.Duration) (resolvedInitial, resolvedMax time.Duration) {
	if initial <= 0 {
		initial = defaultTerminalRetryInitial
	}
	if maxDelay <= 0 {
		maxDelay = defaultTerminalRetryMax
	}
	if maxDelay < initial {
		maxDelay = initial
	}
	return initial, maxDelay
}

//nolint:gocritic,maintidx // taken by value so a caller cannot change a built executor; wires every field once
func NewExecutor(cfg ExecutorConfig) *Executor {
	httpClient := resolveExecutorHTTPClient(cfg)
	queueMetrics := resolveQueueMetrics()

	cacheDeps := workerCacheDeps{
		Redis:    cfg.RedisClient,
		Bus:      cfg.CacheBus,
		Registry: cfg.CacheRegistry,
	}
	jobCache := newTierJobCache(cfg.JobCacheTTL, cacheDeps)
	jobVersionCache := newTierVersionedJobCache(cfg.VersionCacheTTL, cacheDeps)
	runVersionCache := newTierPipelineRunVersionCache(cfg.RunVersionCacheTTL, cacheDeps)
	stepsVersionCache := newTierPipelineStepsVersionCache(cfg.VersionCacheTTL, cacheDeps)
	jobHealthCache := newTierJobHealthCache(cfg.JobHealthCacheTTL)
	terminalRetryInitial, terminalRetryMax := resolveTerminalRetryBackoff(cfg.TerminalRetryInitial, cfg.TerminalRetryMax)

	e := &Executor{
		pool:                     cfg.Pool,
		concurrencyLimit:         cfg.ConcurrencyLimit,
		queue:                    cfg.Queue,
		gates:                    gateParkerOf(cfg.Queue),
		wake:                     cfg.Wake,
		store:                    cfg.Store,
		calls:                    newCallRecorder(cfg.Store),
		httpClient:               httpClient,
		defaultAttemptTimeout:    cfg.ExecutorHTTPTimeout,
		claimTimeout:             cfg.ClaimTimeout,
		endpointGuard:            httputil.AllowPrivate(cfg.AllowPrivateEndpoints).WithRequireTLS(cfg.EndpointRequireTLS),
		endpointRequireTLS:       cfg.EndpointRequireTLS,
		pollInterval:             cfg.PollInterval,
		wakePollGap:              cfg.WakePollGap,
		wakePollGapMax:           cfg.WakePollGapMax,
		heartbeat:                NewHeartbeatSender(cfg.Store, cfg.HeartbeatInterval),
		metrics:                  cfg.Metrics,
		pipelineCallback:         cfg.PipelineCallback,
		partitionCycle:           buildPartitionCycle(cfg.Partitions, cfg.PartitionWeights),
		bulkhead:                 NewShardedBulkhead(cfg.DefaultJobMaxConcurrency),
		circuitThreshold:         defaultCircuitFailureThreshold,
		circuitOpenFor:           defaultCircuitOpenDuration,
		logger:                   slog.Default(),
		terminalRetryTimeout:     resolveTerminalRetryTimeout(cfg.TerminalRetryTimeout),
		terminalRetryInitial:     terminalRetryInitial,
		terminalRetryMax:         terminalRetryMax,
		adaptiveTimeoutEnabled:   cfg.AdaptiveTimeoutEnabled,
		executionTraceMode:       normalizeExecutionTraceMode(cfg.ExecutionTraceMode),
		eventCh:                  make(chan runEventEnvelope, resolveEventChannelSize(cfg.EventChannelSize)),
		eventChannelSize:         resolveEventChannelSize(cfg.EventChannelSize),
		saturationLastWarn:       make(map[eventChannelKind]time.Time),
		maxDequeueBatchSize:      cfg.MaxDequeueBatchSize,
		defaultJobMaxConcurrency: cfg.DefaultJobMaxConcurrency,
		jobCache:                 jobCache,
		jobVersionCache:          jobVersionCache,
		runVersionCache:          runVersionCache,
		stepsVersionCache:        stepsVersionCache,
		jobHealthCache:           jobHealthCache,
		endpointGuardCache:       dispatch.NewGuardCache(cfg.EndpointGuardCacheTTL),
		dispatchSecretsCache: newExecutorMetadataCache(
			dispatchMetadataCacheTTL,
			cloneJobSecrets,
		),
		endpointOverrideCache:   newExecutorMetadataCache[string](dispatchMetadataCacheTTL, nil),
		memoryPressureThreshold: cfg.MemoryPressureThresholdPct,
		maxSnoozeCount:          cfg.MaxSnoozeCount,
		jwtSigningKey:           cfg.JWTSigningKey,
		externalAPIURL:          cfg.ExternalAPIURL,
		defaultRegion:           cfg.DefaultRegion,
		mode:                    cfg.Mode,
		version:                 cfg.Version,
		runAdmission:            cfg.RunAdmission,
		values:                  valuesOr(cfg.Values),
		runCostRecorder:         cfg.RunCostRecorder,
		deadLetterCap:           cfg.DeadLetterCap,
		secretDecryptor:         cfg.SecretDecryptor,
		healthScorer: NewHealthScorer(
			cfg.Store,
			WithHealthSuccessSampleInterval(cfg.EndpointHealthSuccessSampleInterval),
			WithHealthProbeCooldown(domain.EndpointProbeCooldown),
		),
		circuitSuccessSampleInterval: cfg.EndpointCircuitSuccessSampleInterval,
		lastCircuitSuccess:           make(map[string]time.Time),
		drain:                        newDrainController(queueMetrics),
		stop:                         make(chan struct{}),
		done:                         make(chan struct{}),
		drained:                      make(chan struct{}),
		degradedPollInterval:         resolveDegradedPollInterval(cfg.DegradedPollInterval),
		degraded:                     cfg.Degraded,
		dbCircuit:                    queue.NewDBCircuit(cfg.DBCircuitConfig),
		queueSnapshotter:             cfg.QueueSnapshotter,
		workerDispatcher:             cfg.WorkerDispatcher,
		queueMetrics:                 queueMetrics,
	}
	// Completions are written in batches, which needs a handle that runs a statement as well
	// as opens a transaction; every pool does.
	if db, ok := cfg.TxPool.(store.DBTX); ok {
		queries := store.New(db)
		queries.SetWebhookMaxAttempts(cfg.WebhookMaxAttempts)
		e.completions = newCompletionCoalescer(queries, cfg.CompletionWindow, cfg.Metrics)
	}
	return e
}

// resolveQueueMetrics fetches the singleton queue metrics handle once at
// executor construction. Returns nil when the metrics subsystem failed
// to initialise so hot-path callers can nil-guard cheaply instead of
// re-entering the sync.Once on every emit.
func resolveQueueMetrics() *queue.QueueMetrics {
	qm, err := queue.Metrics()
	if err != nil {
		return nil
	}
	return qm
}
