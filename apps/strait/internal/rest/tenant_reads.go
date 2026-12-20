package rest

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// Handlers read runs, jobs, pipelines, pipeline runs and webhook subscriptions
// by id through these. A caller with a project reads inside it, so the statement
// itself leaves out the rows of other projects. A caller on the internal secret
// that named no project reads by id.

func (s *Server) tenantRun(ctx context.Context, id string) (*domain.JobRun, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return s.runStore().GetRun(ctx, id)
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	return s.runStore().GetRunScoped(ctx, scope, id)
}

func (s *Server) tenantJob(ctx context.Context, id string) (*domain.Job, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return s.jobStore().GetJob(ctx, id)
	}
	scope, err := requestScopeIn(ctx, projectID)
	if err != nil {
		return nil, err
	}
	return s.jobStore().GetJobScoped(ctx, scope, id)
}

// projectJob is a job of the caller's project in any environment, for a caller
// that applies its own environment rule to what it reads: it filters a list,
// or answers something other than not found for another environment.
func (s *Server) projectJob(ctx context.Context, id string) (*domain.Job, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return s.jobStore().GetJob(ctx, id)
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return s.jobStore().GetJobScoped(ctx, scope, id)
}

// Pipelines and their runs belong to the whole project. The environment of an
// environment-bound key is checked against the jobs their steps reach.

func (s *Server) tenantPipeline(ctx context.Context, id string) (*domain.Pipeline, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return s.pipelineStore().GetPipeline(ctx, id)
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return s.pipelineStore().GetPipelineScoped(ctx, scope, id)
}

func (s *Server) tenantPipelineRun(ctx context.Context, id string) (*domain.PipelineRun, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return s.pipelineRunStore().GetPipelineRun(ctx, id)
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return s.pipelineRunStore().GetPipelineRunScoped(ctx, scope, id)
}

type webhookSubscriptionReader interface {
	GetWebhookSubscription(ctx context.Context, id string) (*domain.WebhookSubscription, error)
	GetWebhookSubscriptionScoped(ctx context.Context, scope store.ProjectScope, id string) (*domain.WebhookSubscription, error)
}

func tenantWebhookSubscription(ctx context.Context, subscriptions webhookSubscriptionReader, id string) (*domain.WebhookSubscription, error) {
	projectID := projectIDFromContext(ctx)
	if projectID == "" {
		return subscriptions.GetWebhookSubscription(ctx, id)
	}
	scope, err := requestProjectScope(projectID)
	if err != nil {
		return nil, err
	}
	return subscriptions.GetWebhookSubscriptionScoped(ctx, scope, id)
}
