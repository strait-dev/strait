package api

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// The store of the runs area. The fenced calls of a run's own token are
// activeRunMutationStore, declared with the SDK handlers.

// RunStore is what the run handlers need: lookup, creation, state changes and
// cancellation.
type RunStore interface {
	GetRun(ctx context.Context, id string) (*domain.JobRun, error)
	GetRunScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.JobRun, error)
	GetRunStatus(ctx context.Context, id string) (domain.RunStateName, error)
	CreateRun(ctx context.Context, run *domain.JobRun) error
	GetRunByIdempotencyKey(ctx context.Context, jobID, idempotencyKey string) (*domain.JobRun, error)
	ListRunsByProjectScoped(ctx context.Context, scope store.TenantScope, filter store.RunListFilter) ([]domain.JobRun, error)
	ListChildRunsScoped(ctx context.Context, scope store.TenantScope, parentRunID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListHiddenRunIDs(ctx context.Context, scope store.TenantScope, ids []string) ([]string, error)
	ListRunLineageScoped(ctx context.Context, scope store.TenantScope, runID string, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	UpdateRunStatusScoped(ctx context.Context, scope store.TenantScope, id string, from, to domain.RunStateName, fields map[string]any) error
	KeepRunPaused(ctx context.Context, scope store.TenantScope, runID string) (bool, error)
	UpdateRunDebugMode(ctx context.Context, scope store.TenantScope, runID string, debugMode bool) error
	ReadDebugBundle(ctx context.Context, scope store.TenantScope, runID string, read func(*store.DebugBundleParts) error) error
	RescheduleRun(ctx context.Context, scope store.TenantScope, runID string, scheduledAt time.Time, payload json.RawMessage) error
	ResetRunIdempotencyKey(ctx context.Context, scope store.TenantScope, runID string) error
	GetRunsByIDs(ctx context.Context, ids []string) (map[string]*domain.JobRun, error)
	GetRunsByIDsScoped(ctx context.Context, scope store.TenantScope, ids []string) (map[string]*domain.JobRun, error)
	BulkCancelRunsScoped(ctx context.Context, scope store.TenantScope, ids []string, finishedAt time.Time, reason string) ([]store.BulkCancelResult, error)
	BulkCancelByFilterScoped(ctx context.Context, scope store.TenantScope, f store.BulkCancelFilter, now time.Time, reason string) ([]string, error)
	CancelDescendantsOfRunsScoped(ctx context.Context, scope store.TenantScope, parentIDs []string, finishedAt time.Time, reason string) (store.CanceledDescendants, error)
}

// RunIntakeStore is what the trigger handlers ask before a run exists: dedup, quota,
// child limits, debouncing and batch buffering.
type RunIntakeStore interface {
	FindRecentRunByPayload(ctx context.Context, jobID string, payload json.RawMessage, window time.Duration) (*domain.JobRun, error)
	CountRunsForJobSince(ctx context.Context, jobID string, window time.Duration) (int, error)
	CountProjectQueuedRuns(ctx context.Context, projectID string) (int, error)
	CountProjectActiveRuns(ctx context.Context, projectID string) (int, error)
	CountChildRunsForUpdate(ctx context.Context, scope store.ProjectScope, parentRunID string) (int, error)
	GetRunEnvironmentID(ctx context.Context, scope store.ProjectScope, runID string) (string, error)
	AwaitRunChild(ctx context.Context, runID string) error
	UpsertDebouncePending(ctx context.Context, d *domain.DebouncePending) error
	InsertBatchBufferItem(ctx context.Context, item *domain.BatchBufferItem) error
	CountBatchBufferItems(ctx context.Context, jobID, batchKey string) (int, error)
	DrainBatchBuffer(ctx context.Context, jobID, batchKey string, limit int) ([]domain.BatchBufferItem, error)
}

// DeadLetterStore is what the dead letter handlers need.
type DeadLetterStore interface {
	ListDeadLetterRunsScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListDeadLetterRunsFilteredScoped(ctx context.Context, scope store.TenantScope, jobID *string, masked *bool, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	ListDeadLetterRunIDs(ctx context.Context, scope store.TenantScope, limit int) ([]string, error)
	ReplayDeadLetter(ctx context.Context, scope store.TenantScope, runID string, audit *domain.AuditEvent, enqueue func(context.Context, store.DBTX) error) error
	LockDeadLetterRuns(ctx context.Context, scope store.ProjectScope, runIDs []string) error
	HasRateLimitedJob(ctx context.Context, scope store.ProjectScope, runIDs []string) (bool, error)
	UnmaskDLQRun(ctx context.Context, scope store.TenantScope, runID string) error
	PurgeDLQRun(ctx context.Context, scope store.TenantScope, runID string) error
}

// RunDataStore is what the handlers of a run's records need: checkpoints, outputs,
// events, state, resource snapshots and iterations.
type RunDataStore interface {
	CreateRunCheckpoint(ctx context.Context, checkpoint *domain.RunCheckpoint) error
	ListRunCheckpoints(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunCheckpoint, error)
	GetRunCheckpointBySequence(ctx context.Context, scope store.ProjectScope, runID string, sequence int) (*domain.RunCheckpoint, error)
	ListRunOutputs(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunOutput, error)
	ListEvents(ctx context.Context, runID string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error)
	ListEventsByRunFiltered(ctx context.Context, runID string, level, eventType string, limit int, cursor *domain.PageCursor) ([]domain.RunEvent, error)
	ListRunStateScoped(ctx context.Context, scope store.ProjectScope, runID string) ([]domain.RunState, error)
	ListRunResourceSnapshots(ctx context.Context, runID string, from, to *time.Time, limit int) ([]domain.RunResourceSnapshot, error)
	CountRunIterations(ctx context.Context, runID string) (int, error)
	CreateRunIteration(ctx context.Context, iter *domain.RunIteration) error
}

// BatchOperationStore is what the bulk trigger and batch handlers need.
type BatchOperationStore interface {
	CreateBatchOperation(ctx context.Context, op *domain.BatchOperation) error
	FinalizeBatchOperation(ctx context.Context, scope store.ProjectScope, batchID string, createdCount int) error
	GetBatchOperation(ctx context.Context, scope store.TenantScope, batchID string) (*domain.BatchOperation, error)
	ListBatchOperations(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.BatchOperation, error)
}

// IdempotencyStore holds the request idempotency keys that are not tied to a run row.
type IdempotencyStore interface {
	TryAcquireIdempotencyKey(ctx context.Context, scope store.ProjectScope, key, requestHash string, ttl time.Duration) (string, int, http.Header, []byte, error)
	CompleteIdempotencyKey(ctx context.Context, scope store.ProjectScope, key string, responseStatus int, responseHeaders http.Header, responseBody []byte) error
	DeleteIdempotencyKey(ctx context.Context, scope store.ProjectScope, key string) (int64, error)
}

var (
	_ RunStore            = (*store.Queries)(nil)
	_ RunIntakeStore      = (*store.Queries)(nil)
	_ DeadLetterStore     = (*store.Queries)(nil)
	_ RunDataStore        = (*store.Queries)(nil)
	_ BatchOperationStore = (*store.Queries)(nil)
	_ IdempotencyStore    = (*store.Queries)(nil)
)

func (s *Server) runStore() RunStore { return s.store }

func (s *Server) runIntakeStore() RunIntakeStore { return s.store }

func (s *Server) deadLetterStore() DeadLetterStore { return s.store }

func (s *Server) runDataStore() RunDataStore { return s.store }

func (s *Server) batchOperationStore() BatchOperationStore { return s.store }

func (s *Server) idempotencyStore() IdempotencyStore { return s.store }

func (s *Server) sdkStore() activeRunMutationStore { return s.store }
