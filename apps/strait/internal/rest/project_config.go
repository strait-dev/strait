package rest

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/usage"
)

// ProjectConfigStore is the lock on the configuration of one project (specs/bundle-apply), and what only the
// apply of a bundle reads and writes of it.
type ProjectConfigStore interface {
	LockProjectConfig(ctx context.Context, scope store.ProjectScope) error
	ShareProjectConfig(ctx context.Context, scope store.ProjectScope) error
	ReadProjectConfig(ctx context.Context, scope store.ProjectScope) (*store.ProjectConfig, error)
	ChangeWebhookSubscription(ctx context.Context, scope store.ProjectScope, sub *domain.WebhookSubscription) error
	SetEnvironmentVariables(ctx context.Context, scope store.TenantScope, env *domain.Environment, variables map[string]string) error
	CreateSchedule(ctx context.Context, scope store.TenantScope, schedule *domain.Schedule) error
	UpdateSchedule(ctx context.Context, scope store.TenantScope, id string, change domain.ScheduleChange) (*domain.Schedule, error)
}

var _ ProjectConfigStore = (*store.Queries)(nil)

func (s *Server) projectConfigStore() ProjectConfigStore { return s.store }

// shareProjectConfig keeps the apply of a bundle out of the project until the request's transaction ends.
// The store does it in each write of a job, a pipeline, an environment or a job group; a handler does it
// itself before any other lock it takes. Without a transaction there is nothing to hold the lock.
func (s *Server) shareProjectConfig(ctx context.Context, projectID string) error {
	if !store.HoldsConnection(ctx) {
		return nil
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return err
	}
	if err := s.projectConfigStore().ShareProjectConfig(ctx, scope); err != nil {
		return internalError("failed to lock the project configuration", err)
	}
	return nil
}

// shareConfigBefore is shareProjectConfig ahead of the lock of a limit on something a bundle holds.
func (s *Server) shareConfigBefore(ctx context.Context, projectID string, key usage.LimitKey) error {
	switch key {
	case usage.LimitJobs, usage.LimitCronSchedules, usage.LimitEnvironments:
		return s.shareProjectConfig(ctx, projectID)
	default:
		return nil
	}
}

// changeProjectConfig runs a write of the store that does not take the lock by itself, in the request's
// transaction or in one of its own.
func (s *Server) changeProjectConfig(ctx context.Context, projectID string, write func(context.Context) error) error {
	locked := func(ctx context.Context) error {
		if err := s.shareProjectConfig(ctx, projectID); err != nil {
			return err
		}
		return write(ctx)
	}
	if store.HoldsConnection(ctx) {
		return locked(ctx)
	}
	return s.inSavepoint(ctx, nil, func(ctx context.Context, _ store.DBTX) error { return locked(ctx) })
}
