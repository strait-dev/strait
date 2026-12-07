package usage

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	// HTTPCostPerRunMicrousd is the flat cost recorded for a completed HTTP
	// execution mode run.
	HTTPCostPerRunMicrousd int64 = 20
	// WorkerCostPerRunMicrousd is the flat cost recorded for a completed
	// worker execution mode run.
	WorkerCostPerRunMicrousd int64 = 20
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

// NewRunCostRecorder creates a recorder. store must not be nil.
// rdb may be nil; when nil the idempotency guard is skipped (callers without
// Redis should ensure they only call Record* once per runID themselves).
func NewRunCostRecorder(store CostStore, rdb redis.Cmdable, logger *slog.Logger) *RunCostRecorder {
	if logger == nil {
		logger = slog.Default()
	}
	return &RunCostRecorder{
		store:  store,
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
	return r.record(ctx, orgID, projectID, runID, HTTPCostPerRunMicrousd, "http")
}

// RecordWorkerRunCost writes a flat 20 micro-USD cost row for a billable Worker run.
// projectID and runID are required; orgID is empty for a project with no organization.
func (r *RunCostRecorder) RecordWorkerRunCost(ctx context.Context, orgID, projectID, runID string) error {
	return r.record(ctx, orgID, projectID, runID, WorkerCostPerRunMicrousd, "worker")
}

// RecordRunCost resolves the project's organization and records the flat cost
// of a completed run. workerMode selects the worker rate; otherwise the HTTP
// rate applies. Every project records it, so that its budgets fill, with or
// without an organization.
func (r *RunCostRecorder) RecordRunCost(ctx context.Context, projectID, runID string, workerMode bool) error {
	if r == nil || projectID == "" {
		return nil
	}
	orgID, err := r.store.GetProjectOrgID(ctx, projectID)
	if err != nil {
		return fmt.Errorf("resolving org for run cost (project=%s run=%s): %w", projectID, runID, err)
	}
	if workerMode {
		return r.RecordWorkerRunCost(ctx, orgID, projectID, runID)
	}
	return r.RecordHTTPRunCost(ctx, orgID, projectID, runID)
}

func (r *RunCostRecorder) record(ctx context.Context, orgID, projectID, runID string, costMicroUSD int64, executionMode string) error {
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
	if r.rdb != nil {
		idempotencyKey = "strait:cost_recorded:" + runID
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
		idempotencyKey = "strait:cost_recorded:" + runID
	}

	now := time.Now().UTC()
	today := now.Truncate(24 * time.Hour)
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
			if delErr := r.rdb.Del(context.Background(), idempotencyKey).Err(); delErr != nil {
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
	if store, ok := r.store.(durableCostStore); ok && idempotencyKey != "" {
		return store.RecordCostEvent(ctx, rec, idempotencyKey, executionMode)
	}
	if err := r.store.UpsertCostRecord(ctx, rec); err != nil {
		return false, err
	}
	return true, nil
}
