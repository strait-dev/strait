package usage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"

	"strait/internal/domain"
	"strait/internal/store"
)

const oneDay = 24 * time.Hour

const (
	// HTTPCostPerRunMicrousd is the flat cost recorded for a completed HTTP
	// execution mode run.
	HTTPCostPerRunMicrousd = domain.HTTPRunCostMicroUSD
	// WorkerCostPerRunMicrousd is the flat cost recorded for a completed
	// worker execution mode run.
	WorkerCostPerRunMicrousd = domain.WorkerRunCostMicroUSD
)

// ErrRunIDRequired is returned when a run cost is recorded without a run id.
// The run id is the idempotency key that keeps a retried completion from being
// billed twice, so a call without one is refused instead of recorded unguarded.
var ErrRunIDRequired = errors.New("usage: run id is required to record a run cost")

// costRecordedTTL is the Redis key TTL for the idempotency guard. 48 hours
// covers any realistic retry window (worker reconnect, dispatcher requeue,
// idempotency-key replay) without consuming unbounded memory.
const costRecordedTTL = 48 * time.Hour

const (
	costRecordMaxAttempts       = 5
	costRecordRetryInitialDelay = 50 * time.Millisecond
	costRecordRetryMaxDelay     = 500 * time.Millisecond
)

type durableCostStore interface {
	RecordCostEvent(ctx context.Context, rec *CostRecord, idempotencyKey, executionMode string) (bool, error)
}

// projectOrgStore is a durable store whose write names a run's organization from the run's
// project when the record has none, in the statement that writes the ledger row. The recorder
// does not look the organization up for it first, which is one round trip less per cost.
type projectOrgStore interface {
	durableCostStore
	OrgFromProject()
}

// RunCostRecorder writes the flat per-run cost to usage_daily as compute_cost.
// The usage reads sum these rows; cost budgets sum the cost ledger written with them.
//
// All execution modes (HTTP and Worker) record the flat rate of
// HTTPCostPerRunMicrousd / WorkerCostPerRunMicrousd (currently both 20 micro-USD).
//
// A Redis SetNX gate ensures each runID is recorded AT MOST ONCE even when the
// caller retries. When Redis errors the recorder falls back to the durable
// dedup store; when a DB write fails it releases the Redis claim and returns
// the error so the caller can retry rather than lose the cost.
type RunCostRecorder struct {
	store  CostStore
	rdb    redis.Cmdable
	logger *slog.Logger

	maxRecordAttempts int
	retryInitialDelay time.Duration
	retryMaxDelay     time.Duration
}

// NewRunCostRecorder creates a recorder. st must not be nil.
// rdb may be nil; when nil the idempotency guard is skipped (callers without
// Redis should ensure they only call Record* once per runID themselves).
func NewRunCostRecorder(st CostStore, rdb redis.Cmdable, logger *slog.Logger) *RunCostRecorder {
	if logger == nil {
		logger = slog.Default()
	}
	return &RunCostRecorder{
		store:  st,
		rdb:    rdb,
		logger: logger,

		maxRecordAttempts: costRecordMaxAttempts,
		retryInitialDelay: costRecordRetryInitialDelay,
		retryMaxDelay:     costRecordRetryMaxDelay,
	}
}

// RecordHTTPRunCost writes a flat 20 micro-USD cost row for a billable HTTP run.
// projectID and runID are required; orgID is empty for a project with no organization.
func (r *RunCostRecorder) RecordHTTPRunCost(ctx context.Context, orgID, projectID, runID string) error {
	return r.record(ctx, orgID, projectID, runID, HTTPCostPerRunMicrousd, "http", true)
}

// RecordWorkerRunCost writes a flat 20 micro-USD cost row for a billable Worker run.
// projectID and runID are required; orgID is empty for a project with no organization.
func (r *RunCostRecorder) RecordWorkerRunCost(ctx context.Context, orgID, projectID, runID string) error {
	return r.record(ctx, orgID, projectID, runID, WorkerCostPerRunMicrousd, "worker", true)
}

// RecordRunCost resolves the project's organization and records the flat cost
// of a completed run. workerMode selects the worker rate; otherwise the HTTP
// rate applies. Every project records it, so that its budgets fill, with or
// without an organization.
func (r *RunCostRecorder) RecordRunCost(ctx context.Context, projectID, runID string, workerMode bool) error {
	return r.recordRunCost(ctx, projectID, runID, workerMode, true)
}

// SweepOwed records the cost of the runs that finished and were not charged, because the
// process that moved them was killed before it wrote the cost. It returns how many it recorded.
// Any number of nodes may run it: the ledger refuses a second row of a run, and the write that
// records the cost clears the debt.
//
// The Redis claim of the run is not asked: the process that took it may be the dead one, and
// the ledger key is what keeps the cost from being written twice.
//
// Each debt is tried once. One that cannot be written keeps its row for the next sweep and does
// not keep the debts after it waiting; the error counts the debts that failed and names the first
// ones.
func (r *RunCostRecorder) SweepOwed(ctx context.Context) (int, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "usage.SweepOwedRunCosts")
	defer span.End()
	if r == nil {
		return 0, nil
	}
	owed, ok := r.store.(owedCostStore)
	if !ok {
		return 0, nil
	}
	system := store.NewSystemScope("run-cost-sweep")
	once := *r
	once.maxRecordAttempts = 1
	var (
		swept, failed int
		after         store.OwedRunCost
		errs          []error
	)
	for ctx.Err() == nil {
		debts, err := owed.ListOwedRunCosts(ctx, system, owedCostGrace, after, owedCostBatch)
		if err != nil {
			errs = append(errs, err)
			break
		}
		failures := once.recordDebts(ctx, debts)
		swept += len(debts) - len(failures)
		errs = append(errs, failures[:min(len(failures), max(owedCostErrors-failed, 0))]...)
		failed += len(failures)
		if len(debts) < owedCostBatch {
			break
		}
		after = debts[len(debts)-1]
	}
	span.SetAttributes(attribute.Int("recorded", swept))
	if err := errors.Join(errs...); err != nil {
		span.RecordError(err)
		return swept, fmt.Errorf("sweeping owed run costs, %d not recorded: %w", failed, err)
	}
	return swept, nil
}

// recordDebts records each debt and returns the errors of those it could not write.
func (r *RunCostRecorder) recordDebts(ctx context.Context, debts []store.OwedRunCost) []error {
	var failures []error
	for _, debt := range debts {
		if err := r.recordRunCost(ctx, debt.ProjectID, debt.RunID, debt.WorkerMode, false); err != nil {
			failures = append(failures, err)
		}
	}
	return failures
}

// owedCostStore lists the finished runs whose cost no process has recorded.
type owedCostStore interface {
	ListOwedRunCosts(ctx context.Context, system store.SystemScope, grace time.Duration, after store.OwedRunCost, limit int) ([]store.OwedRunCost, error)
}

const (
	// owedCostGrace is how long a debt belongs to the process that is writing it: longer than
	// its retries, which take about a second.
	owedCostGrace = 30 * time.Second
	owedCostBatch = 200
	// owedCostErrors bounds the failed debts that the error of one sweep names.
	owedCostErrors = 5
)

func (r *RunCostRecorder) recordRunCost(ctx context.Context, projectID, runID string, workerMode, viaRedis bool) error {
	if r == nil || projectID == "" {
		return nil
	}
	var orgID string
	if _, resolves := r.store.(projectOrgStore); !resolves {
		var err error
		if orgID, err = r.store.GetProjectOrgID(ctx, projectID); err != nil {
			return fmt.Errorf("resolving org for run cost (project=%s run=%s): %w", projectID, runID, err)
		}
	}
	if workerMode {
		return r.record(ctx, orgID, projectID, runID, WorkerCostPerRunMicrousd, "worker", viaRedis)
	}
	return r.record(ctx, orgID, projectID, runID, HTTPCostPerRunMicrousd, "http", viaRedis)
}

// record writes one run's cost. viaRedis asks the Redis claim first, which spares the database
// a repeat; the ledger key is what makes the write once-only either way.
//
//nolint:gocognit,maintidx // claim, write and release of one cost record, in order
func (r *RunCostRecorder) record(ctx context.Context, orgID, projectID, runID string, costMicroUSD int64, executionMode string, viaRedis bool) error { //nolint:unparam // HTTP and worker runs cost the same today
	if projectID == "" {
		return nil
	}

	// Idempotency gate: use Redis SetNX to ensure each runID is billed at most once.
	// Fail closed on Redis error so retries don't silently double-bill.
	var idempotencyKey string
	idempotencyClaimed := false
	if runID == "" {
		return ErrRunIDRequired
	}
	if r.rdb != nil && viaRedis {
		idempotencyKey = store.RunCostKey(runID)
		set, err := r.rdb.SetNX(ctx, idempotencyKey, "1", costRecordedTTL).Result()
		if err != nil {
			r.logger.Warn("usage cost recorder: redis idempotency unavailable; falling back to durable DB idempotency",
				"org_id", orgID, "project_id", projectID, "run_id", runID, "execution_mode", executionMode, "error", err)
		}
		if err == nil && !set {
			r.logger.Debug("skipping duplicate cost record", "run_id", runID,
				"org_id", orgID, "execution_mode", executionMode)
			return nil
		}
		idempotencyClaimed = err == nil
	} else {
		idempotencyKey = store.RunCostKey(runID)
	}

	now := time.Now().UTC()
	today := now.Truncate(oneDay)
	// ID/CreatedAt/UpdatedAt must be set explicitly: UpsertCostRecord passes
	// every column by parameter, so the schema's DEFAULT clauses do not fire.
	// Without an explicit ID, the second insert in a day under a different
	// (org, project, period_date) tuple would collide on PRIMARY KEY id=''.
	rec := &CostRecord{
		ID:               uuid.NewString(),
		OrgID:            orgID,
		ProjectID:        projectID,
		RunID:            runID,
		PeriodDate:       today,
		RunsCount:        1,
		ComputeCostMicro: costMicroUSD,
		CreatedAt:        now,
		UpdatedAt:        now,
	}

	recorded, err := r.recordUsageWithRetry(ctx, rec, idempotencyKey, executionMode)
	if err != nil {
		// Release the Redis idempotency claim so a subsequent retry can
		// record. Without this, the SetNX claim outlives the failed DB write
		// and any retry within costRecordedTTL silently skips recording;
		// the cost is permanently lost. Best-effort: log and continue if
		// the release itself fails (the runID will simply be unrecorded
		// until the TTL expires, which is the prior failure mode).
		if idempotencyClaimed {
			if delErr := r.rdb.Del(context.Background(), idempotencyKey).Err(); delErr != nil { //nolint:contextcheck // the claim is released even when ctx is cancelled
				r.logger.Warn("usage cost recorder: failed to release idempotency key after DB error",
					"run_id", runID, "redis_key", idempotencyKey, "error", delErr)
			}
		}
		return fmt.Errorf("recording %s run cost (org=%s project=%s run=%s): %w",
			executionMode, orgID, projectID, runID, err)
	}
	if !recorded {
		r.logger.Debug("skipping duplicate durable cost record", "run_id", runID,
			"org_id", orgID, "execution_mode", executionMode)
		return nil
	}

	return nil
}

//nolint:gocognit // one retry loop with its defaults
func (r *RunCostRecorder) recordUsageWithRetry(ctx context.Context, rec *CostRecord, idempotencyKey, executionMode string) (bool, error) {
	attempts := r.maxRecordAttempts
	if attempts <= 0 {
		attempts = 1
	}
	delay := r.retryInitialDelay
	if delay <= 0 {
		delay = costRecordRetryInitialDelay
	}
	maxDelay := r.retryMaxDelay
	if maxDelay <= 0 {
		maxDelay = delay
	}

	var lastErr error
	for attempt := 1; attempt <= attempts; attempt++ {
		recorded, err := r.recordUsageOnce(ctx, rec, idempotencyKey, executionMode)
		if err == nil {
			return recorded, nil
		}
		lastErr = err
		if attempt == attempts {
			break
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return false, ctx.Err()
		case <-timer.C:
		}
		delay *= 2
		if delay > maxDelay {
			delay = maxDelay
		}
	}
	return false, lastErr
}

func (r *RunCostRecorder) recordUsageOnce(ctx context.Context, rec *CostRecord, idempotencyKey, executionMode string) (bool, error) {
	if st, ok := r.store.(durableCostStore); ok && idempotencyKey != "" {
		return st.RecordCostEvent(ctx, rec, idempotencyKey, executionMode)
	}
	if err := r.store.UpsertCostRecord(ctx, rec); err != nil {
		return false, err
	}
	return true, nil
}
