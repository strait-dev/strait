package worker

import (
	"context"
	"time"

	"strait/internal/dispatch"
	"strait/internal/dispatch/workertask"
	"strait/internal/domain"
	"strait/internal/queue"
	"strait/internal/store"
)

// ExecutorStore is the subset of store operations needed by Executor.
type ExecutorStore interface {
	GetJobScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.Job, error)
	GetJobAtVersionScoped(ctx context.Context, scope store.ProjectScope, jobID string, version int) (*domain.Job, error)
	GetWorkflowStepRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowStepRun, error)
	GetWorkflowRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WorkflowRun, error)
	ListStepsByWorkflowVersionScoped(ctx context.Context, scope store.ProjectScope, workflowID string, version int) ([]domain.WorkflowStep, error)
	ListJobSecretsByJob(ctx context.Context, scope store.ProjectScope, jobID, environment string) ([]domain.JobSecret, error)
	UpdateRunStatus(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	SnoozeRunWithLock(ctx context.Context, id string, from, to domain.RunStateName, fields map[string]any) error
	UpdateHeartbeat(ctx context.Context, id string) error
	CanDispatchEndpoint(ctx context.Context, endpointURL string, now time.Time) (bool, *time.Time, error)
	RecordEndpointCircuitFailure(
		ctx context.Context,
		endpointURL string,
		now time.Time,
		threshold int,
		openDuration time.Duration,
	) error
	RecordEndpointCircuitSuccess(ctx context.Context, endpointURL string) error
	GetJobHealthStatsScoped(ctx context.Context, scope store.ProjectScope, jobID string, since time.Time) (*store.JobHealthStats, error)
	LookupResolvedEnvironmentVariable(ctx context.Context, scope store.TenantScope, id, name string) (value string, found bool, err error)
	GetLatestCheckpointScoped(ctx context.Context, scope store.ProjectScope, runID string) (*domain.RunCheckpoint, error)
	// GetRun reads the run a worker result or the queue names, before its project is known.
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	InsertEvent(ctx context.Context, event *domain.RunEvent) error
	GetEndpointHealthScore(ctx context.Context, endpointURL string) (*domain.EndpointHealthScore, error)
	UpsertEndpointHealthScore(ctx context.Context, score *domain.EndpointHealthScore) error
	ClaimEndpointHealthProbe(ctx context.Context, endpointURL string, cooldown time.Duration) (bool, error)
	AtomicRecordHealthResult(
		ctx context.Context,
		endpointURL string,
		successVal, timeoutVal, errorVal, latencyVal, alpha float64,
		weightSuccess, weightTimeout, weightLatency float64,
		lastLatencyMs float64,
	) (*domain.EndpointHealthScore, error)
	CountExecutingRunsByOrg(ctx context.Context, orgID string) (int, error)
	ListCanceledRunIDs(ctx context.Context, system store.SystemScope, runIDs []string) ([]string, error)
	RecordCallSent(ctx context.Context, scope store.ProjectScope, runID string, claim int64, via store.CallVia) (bool, error)
	RecordCallsSent(ctx context.Context, system store.SystemScope, calls []store.SentCall) ([]bool, error)
	WithdrawCall(ctx context.Context, scope store.ProjectScope, runID string, claim int64, via store.CallVia) error
	SettleIgnoredWorkerAnswer(ctx context.Context, scope store.ProjectScope, answer store.AnsweredClaim) (held bool, err error)
}

type existingRunEnqueuer interface {
	EnqueueExisting(ctx context.Context, run *domain.JobRun) error
}

type executionPolicy struct {
	maxAttempts      int
	timeoutSecs      int
	retryBackoff     domain.RetryBackoffPolicy
	retryInitialSecs int
	retryMaxSecs     int
	retryDelaysSecs  []int
	retryJitterPct   *int
	retryOn          []domain.FailureReason
	// timeoutFromTrigger marks a timeout the run's trigger asked for, which nothing stretches.
	timeoutFromTrigger bool
}

func (p executionPolicy) retryRules() domain.RetryPolicy {
	return domain.RetryPolicy{
		Backoff:          p.retryBackoff,
		InitialDelaySecs: p.retryInitialSecs,
		MaxDelaySecs:     p.retryMaxSecs,
		DelaysSecs:       p.retryDelaysSecs,
		JitterPct:        p.retryJitterPct,
		RetryOn:          p.retryOn,
	}
}

// nextRetryAt returns when the retry after the given failed attempt is due.
func (p executionPolicy) nextRetryAt(attempt int) time.Time {
	return time.Now().Add(retryDelay(p.retryRules(), attempt))
}

// WorkflowCallback is called after a job run reaches a terminal state.
// Nil-safe: if nil, no callback is invoked.
type WorkflowCallback interface {
	OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error
}

// WorkerRunDispatcher is the worker plane as the executor uses it: dispatch
// sends the run, and the executor closes the assignment once the run holds the
// result. cmd/strait injects it through ExecutorConfig.WorkerDispatcher:
// workers.WorkerDispatcher or workers.Sender.
type WorkerRunDispatcher interface {
	dispatch.Workers
	CompleteWorkerTask(ctx context.Context, result *workertask.Result, status domain.WorkerTaskStatus) error
}

type SecretDecryptor interface {
	Decrypt(ciphertext []byte) ([]byte, error)
}

// ConcurrencyLimitProvider is how many runs may be going at once. The executor tells it how many
// are after each claim.
type ConcurrencyLimitProvider interface {
	CurrentLimit() int
	ObserveActive(active int)
}

var _ ConcurrencyLimitProvider = (*AdaptiveConcurrency)(nil)

// GateParker is a queue that holds a run its endpoint's gate refused until the
// gate lets it through.
type GateParker interface {
	ParkBehindGate(ctx context.Context, run *domain.JobRun, gate, reason string) error
}

var _ GateParker = (*queue.PgQueQueue)(nil)

func gateParkerOf(q queue.Queue) GateParker {
	gates, _ := q.(GateParker)
	return gates
}
