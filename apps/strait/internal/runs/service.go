package runs

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
)

// RunStore reads and moves the runs of a tenant scope.
type RunStore interface {
	GetRunScoped(ctx context.Context, scope store.TenantScope, id string) (*domain.JobRun, error)
	ListRunsScoped(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error)
	BulkCancelRunsScoped(ctx context.Context, scope store.TenantScope, ids []string, finishedAt time.Time, reason string) ([]store.BulkCancelResult, error)
}

// ServiceStore is everything Service needs.
type ServiceStore interface {
	TriggerStore
	RunStore
}

var _ ServiceStore = (*store.Queries)(nil)

// Service is the run module's interface: Trigger creates runs, and Get, List
// and Cancel act on the runs of a scope.
type Service struct {
	*Triggerer

	runs RunStore
}

// NewService returns a Service over the store and queue.
func NewService(s ServiceStore, q Queue, opts ...Option) *Service {
	return &Service{Triggerer: NewTriggerer(s, q, opts...), runs: s}
}

// Get returns one run of the scope.
func (s *Service) Get(ctx context.Context, scope store.TenantScope, runID string) (*domain.JobRun, error) {
	run, err := s.runs.GetRunScoped(ctx, scope, runID)
	if err != nil {
		return nil, fmt.Errorf("get run: %w", err)
	}
	return run, nil
}

// List returns summaries of the runs of the scope, newest first, starting before cursor.
func (s *Service) List(ctx context.Context, scope store.TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	list, err := s.runs.ListRunsScoped(ctx, scope, limit, cursor)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return list, nil
}

// Cancel cancels the listed runs of the scope. It writes nothing when any of
// them is outside the scope.
func (s *Service) Cancel(ctx context.Context, scope store.TenantScope, runIDs []string, reason string) ([]store.BulkCancelResult, error) {
	results, err := s.runs.BulkCancelRunsScoped(ctx, scope, runIDs, time.Now().UTC(), reason)
	if err != nil {
		return nil, fmt.Errorf("cancel runs: %w", err)
	}
	return results, nil
}
