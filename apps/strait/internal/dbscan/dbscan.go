// Package dbscan provides shared database row scanning utilities.
package dbscan

import (
	"encoding/json"
	"fmt"
	"time"

	"strait/internal/domain"
)

// Scanner is satisfied by pgx.Row and pgx.Rows.
type Scanner interface {
	Scan(dest ...any) error
}

// ScanRun scans a single run row into a domain.JobRun.
func ScanRun(scanner Scanner) (*domain.JobRun, error) {
	return scanRun(scanner, nil)
}

// ScanRunWithCacheVersion scans a job run row with cache_version appended as
// the final selected column.
func ScanRunWithCacheVersion(scanner Scanner) (*domain.JobRun, error) {
	return scanRun(scanner, func(run *domain.JobRun) []any { return []any{&run.CacheVersion} })
}

// ScanRunWith scans a run row with more columns after those of the run, in the order of extra.
func ScanRunWith(scanner Scanner, extra ...any) (*domain.JobRun, error) {
	return scanRun(scanner, func(*domain.JobRun) []any { return extra })
}

// ScanRunWithClock scans a job run row with the time of the database appended as the final
// selected column, and takes the clock sample of the run from it.
func ScanRunWithClock(scanner Scanner) (*domain.JobRun, error) {
	run, err := scanRun(scanner, func(run *domain.JobRun) []any { return []any{&run.Clock.Database} })
	if err != nil {
		return nil, err
	}
	run.Clock.Process = time.Now()
	return run, nil
}

// ScanClaimedRun scans a job run row a claim returned, with the claim
// generation as the final selected column.
func ScanClaimedRun(scanner Scanner) (*domain.JobRun, error) {
	return scanRun(scanner, func(run *domain.JobRun) []any { return []any{&run.ClaimGeneration} })
}

// ScanQueueClaimedRun is ScanClaimedRun for the row the queue's claim returns, which ends with
// the kind of the run, whether no cost budget could apply to the run when it was claimed and how long it was ready.
func ScanQueueClaimedRun(scanner Scanner) (*domain.JobRun, error) {
	return scanRun(scanner, func(run *domain.JobRun) []any {
		return []any{&run.ClaimGeneration, &run.Kind, &run.NoCostBudget, &run.QueueWait}
	})
}

//nolint:cyclop,gocognit,gocyclo,maintidx // one nil check per nullable column
func scanRun(scanner Scanner, extra func(*domain.JobRun) []any) (*domain.JobRun, error) {
	var run domain.JobRun
	var payload []byte
	var result []byte
	var metadata []byte
	var executionTrace []byte
	var tagsJSON []byte
	var runError *string
	var parentRunID *string
	var idempotencyKey *string
	var pipelineStepRunID *string
	var continuationOf *string
	var jobVersionID *string
	var createdBy *string
	var batchID *string
	var concurrencyKey *string
	var executionMode *string
	var isRollback bool
	var replayOfRunID *string
	var declaredError []byte
	var payloadRef, resultRef []byte
	var scheduleID, scheduleName *string
	dest := []any{
		&run.ID,
		&run.JobID,
		&run.ProjectID,
		&run.Status,
		&run.Attempt,
		&payload,
		&result,
		&metadata,
		&runError,
		&run.FailureReason,
		&run.TriggeredBy,
		&run.ScheduledAt,
		&run.StartedAt,
		&run.FinishedAt,
		&run.HeartbeatAt,
		&run.NextRetryAt,
		&run.ExpiresAt,
		&parentRunID,
		&run.Priority,
		&idempotencyKey,
		&run.JobVersion,
		&run.CreatedAt,
		&pipelineStepRunID,
		&executionTrace,
		&run.DebugMode,
		&continuationOf,
		&run.LineageDepth,
		&tagsJSON,
		&jobVersionID,
		&createdBy,
		&batchID,
		&concurrencyKey,
		&executionMode,
		&isRollback,
		&replayOfRunID,
		&run.MaxAttempts,
		&run.DeadlineAt,
		&run.TimeoutSecsOverride,
		&run.RetryingSince,
		&declaredError,
		&payloadRef,
		&resultRef,
		&scheduleID,
		&scheduleName,
	}
	if extra != nil {
		dest = append(dest, extra(&run)...)
	}

	err := scanner.Scan(dest...)
	if err != nil {
		return nil, err
	}

	if payload != nil {
		run.Payload = json.RawMessage(payload)
	}
	if result != nil {
		run.Result = json.RawMessage(result)
	}
	if declaredError != nil {
		if err := json.Unmarshal(declaredError, &run.DeclaredError); err != nil {
			return nil, fmt.Errorf("unmarshal declared error: %w", err)
		}
	}
	if payloadRef != nil {
		if err := json.Unmarshal(payloadRef, &run.PayloadRef); err != nil {
			return nil, fmt.Errorf("unmarshal payload reference: %w", err)
		}
	}
	if resultRef != nil {
		if err := json.Unmarshal(resultRef, &run.ResultRef); err != nil {
			return nil, fmt.Errorf("unmarshal result reference: %w", err)
		}
	}
	if metadata != nil {
		if err := json.Unmarshal(metadata, &run.Metadata); err != nil {
			return nil, err
		}
		run.TraceID = domain.RunTraceID(run.Metadata)
	}
	if executionTrace != nil {
		var trace domain.ExecutionTrace
		if err := json.Unmarshal(executionTrace, &trace); err != nil {
			return nil, err
		}
		run.ExecutionTrace = &trace
	}
	if runError != nil {
		run.Error = *runError
	}
	if parentRunID != nil {
		run.ParentRunID = *parentRunID
	}
	if idempotencyKey != nil {
		run.IdempotencyKey = *idempotencyKey
	}
	if pipelineStepRunID != nil {
		run.PipelineStepRunID = *pipelineStepRunID
	}
	if continuationOf != nil {
		run.ContinuationOf = *continuationOf
	}
	if len(tagsJSON) > 0 && string(tagsJSON) != "{}" {
		if err := json.Unmarshal(tagsJSON, &run.Tags); err != nil {
			return nil, err
		}
	}
	if jobVersionID != nil {
		run.JobVersionID = *jobVersionID
	}
	if createdBy != nil {
		run.CreatedBy = *createdBy
	}
	if batchID != nil {
		run.BatchID = *batchID
	}
	if concurrencyKey != nil {
		run.ConcurrencyKey = *concurrencyKey
	}
	if executionMode != nil {
		run.ExecutionMode = domain.ExecutionMode(*executionMode)
	}
	run.IsRollback = isRollback
	if scheduleID != nil {
		run.ScheduleID = *scheduleID
	}
	if scheduleName != nil {
		run.ScheduleName = *scheduleName
	}
	if replayOfRunID != nil {
		run.ReplayOfRunID = *replayOfRunID
	}

	return &run, nil
}

// NilIfEmptyString returns nil for empty strings, preserving NULL in SQL inserts.
func NilIfEmptyString(value string) any {
	if value == "" {
		return nil
	}
	return value
}

// NilIfEmptyRawMessage returns nil for empty JSON, preserving NULL in SQL inserts.
func NilIfEmptyRawMessage(value json.RawMessage) any {
	if len(value) == 0 {
		return nil
	}
	return value
}

func NilIfZeroInt(value int) any {
	if value == 0 {
		return nil
	}
	return value
}

// NilIfZeroInt64 returns nil for zero int64 values, preserving NULL in SQL inserts.
func NilIfZeroInt64(value int64) any {
	if value == 0 {
		return nil
	}
	return value
}

// NilIfEmptyIntSlice returns nil for empty slices, preserving NULL in SQL inserts.
func NilIfEmptyIntSlice(value []int) any {
	if len(value) == 0 {
		return nil
	}
	return value
}
