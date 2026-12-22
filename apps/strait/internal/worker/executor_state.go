package worker

import (
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/leonardomso/tick"

	"strait/internal/deadletter"
	"strait/internal/dispatch"
	"strait/internal/domain"
	"strait/internal/httputil"
	"strait/internal/queue"
	"strait/internal/telemetry"
)

// Executor polls the queue and executes job runs via HTTP dispatch.
type Executor struct {
	pool             *Pool
	concurrencyLimit ConcurrencyLimitProvider
	queue            queue.Queue
	// gates is queue when it can hold runs behind an endpoint gate, else nil.
	gates       GateParker
	wake        <-chan struct{}
	store       ExecutorStore
	calls       *callRecorder
	completions *completionCoalescer // nil without a database pool
	httpClient  *http.Client
	// defaultAttemptTimeout is for a job without a timeout; see resolveDefaultAttemptTimeout.
	defaultAttemptTimeout time.Duration
	claimTimeout          time.Duration
	// endpointGuard is the deployment's outbound guard, for the URLs the executor
	// chooses itself.
	endpointGuard      httputil.Guard
	endpointRequireTLS bool
	// workflowCalls makes the calls of workflow runs. Nil leaves a claimed workflow run to its lease.
	workflowCalls  WorkflowCaller
	pollInterval   time.Duration
	wakePollGap    time.Duration
	wakePollGapMax time.Duration
	// lastClaimed is how many runs the last poll claimed.
	lastClaimed                  atomic.Int64
	heartbeat                    *HeartbeatSender
	metrics                      *telemetry.Metrics
	pipelineCallback             PipelineCallback
	workerDispatcher             WorkerRunDispatcher
	partitionCycle               []string
	nextPartition                int
	bulkhead                     *ShardedBulkhead
	circuitThreshold             int
	circuitOpenFor               time.Duration
	circuitSuccessSampleInterval time.Duration
	circuitSuccessMu             sync.Mutex
	lastCircuitSuccess           map[string]time.Time
	healthScorer                 *HealthScorer
	values                       RunValues
	logger                       *slog.Logger
	terminalRetryTimeout         time.Duration
	terminalRetryInitial         time.Duration
	terminalRetryMax             time.Duration
	adaptiveTimeoutEnabled       bool
	executionTraceMode           executionTraceMode
	middlewares                  []ExecutionMiddleware
	subscribers                  []RunEventSubscriber
	eventCh                      chan runEventEnvelope
	eventMu                      sync.RWMutex // held for reading by a send on eventCh, for writing by its close
	eventsClosed                 bool         // eventCh is closed; eventMu guards it
	maxDequeueBatchSize          int
	defaultJobMaxConcurrency     int
	jobCache                     executorJobCache
	jobVersionCache              executorVersionedJobCache
	runVersionCache              *tierPipelineRunVersionCache
	stepsVersionCache            *tierPipelineStepsVersionCache
	jobHealthCache               *tierJobHealthCache
	endpointGuardCache           *dispatch.GuardCache
	dispatchSecretsCache         *executorMetadataCache[[]domain.JobSecret]
	endpointOverrideCache        *executorMetadataCache[string]
	memoryPressureThreshold      float64
	maxSnoozeCount               int
	jwtSigningKey                string
	externalAPIURL               string
	defaultRegion                string
	mode                         string
	version                      string
	runAdmission                 RunAdmission
	runCostRecorder              RunCostRecorder
	costRecordWG                 afterRunWork // the run cost records queued and in flight
	costSettled                  sync.Map     // run id to struct{}: the move that finished the run wrote its cost
	deadLetterCap                *deadletter.Cap
	secretDecryptor              SecretDecryptor
	stop                         chan struct{}
	done                         chan struct{}
	stopOnce                     sync.Once
	drained                      chan struct{} // closed when a drain ended
	drainedOnce                  sync.Once
	background                   *tick.Scope  // the heartbeat and the event loop, opened by Run
	handoffs                     handoffQueue // the finished runs waiting to be handed on to their pipelines, and in flight
	pollInFlight                 atomic.Int64
	runStarted                   atomic.Bool
	drain                        *drainController
	// claimEnded is when the last claim ended. Only the goroutine of Run uses it.
	claimEnded           time.Time
	degradedPollInterval time.Duration
	degraded             queue.DegradedNotifier
	dbCircuit            *queue.DBCircuit
	eventChannelSize     int
	saturationWarnMu     sync.Mutex
	saturationLastWarn   map[eventChannelKind]time.Time
	// queueSnapshotter returns the set of queue names with active workers on
	// this replica. When non-nil, poll performs a second dequeue pass for
	// worker-mode runs filtered to those queues. Injected through
	// the QueueSnapshotter interface (no circular import).
	queueSnapshotter QueueSnapshotter
	slots            workerSlots
	// queueMetrics caches the process-wide queue metrics handle so the
	// hot-path lifecycle emit/drop paths avoid a sync.Once + error-check
	// lookup per event. Resolved once in NewExecutor; may be nil if the
	// metrics subsystem failed to initialise (tests without OTEL).
	queueMetrics *queue.QueueMetrics
	// instanceID is a stable identifier for this process used as the
	// "instance" attribute on multi-instance gauges (notably
	// EventChannelSaturationRatio) so multi-pod deployments can tell
	// which replica is saturated. Resolved lazily once via
	// resolveInstanceID and cached for the life of the executor.
	instanceIDOnce sync.Once
	instanceID     string
}
