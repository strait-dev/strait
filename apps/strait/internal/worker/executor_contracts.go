package worker

import (
	"context"
	"math/rand/v2"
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
	GetPipelineStepRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineStepRun, error)
	GetPipelineRunScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.PipelineRun, error)
	ListStepsByPipelineVersionScoped(ctx context.Context, scope store.ProjectScope, pipelineID string, version int) ([]domain.PipelineStep, error)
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
	maxAttempts int
	timeoutSecs int
	retry       domain.RetryPolicy
	// timeoutFromTrigger marks a timeout the run's trigger asked for, which nothing stretches.
	timeoutFromTrigger bool
}

// nextAttempt decides about the attempt after the one of run that failed for reason at now, a
// time of this process. The policy judges it on the clock of the database, as far as the run
// tells how far that is from this one.
func (p executionPolicy) nextAttempt(run *domain.JobRun, reason domain.FailureReason, retryAfter time.Duration, now time.Time) domain.RetryDecision {
	databaseNow := run.DatabaseTime(now)
	return p.retry.Next(domain.FailedAttempt{
		Attempt:        run.Attempt,
		MaxAttempts:    p.maxAttempts,
		Reason:         reason,
		Now:            databaseNow,
		FirstStartedAt: run.FirstFailureStart(databaseNow),
		RetryAfter:     retryAfter,
		Random:         rand.Float64(), //nolint:gosec // jitter does not need a secure source
	})
}

// PipelineCallback is called after a job run reaches a terminal state.
// Nil-safe: if nil, no callback is invoked.
type PipelineCallback interface {
	OnJobRunTerminal(ctx context.Context, run *domain.JobRun) error
}

// WorkerRunDispatcher is the worker plane as the executor uses it: dispatch
// sends the run, and the executor closes the assignment once the run holds the
// result. cmd/strait injects it through ExecutorConfig.WorkerDispatcher:
// workers.LocalFirst or workers.Sender.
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
	// WorkerShare and ObserveWorkers are for the calls of workers with slots of their own; see AdaptiveConcurrency.
	WorkerShare(total int) int
	ObserveWorkers(active, total int)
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
