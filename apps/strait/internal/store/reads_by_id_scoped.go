package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// The reads by id a request makes on behalf of a tenant. A row outside the
// scope is not found, with the same error as an id that has no row.

// GetJobScoped is GetJob for a job of the scope.
func (q *Queries) GetJobScoped(ctx context.Context, scope TenantScope, id string) (*domain.Job, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetJobScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	job, err := scanJob(q.db.QueryRow(ctx, jobSelect+`
		WHERE id = $1 AND project_id = $2
		  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
		  AND `+liveProject("$2"), id, projectID, environmentID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get job: %w", err)
	}
	return job, nil
}

// GetPipelineScoped is GetPipeline for a pipeline of the project.
func (q *Queries) GetPipelineScoped(ctx context.Context, scope ProjectScope, id string) (*domain.Pipeline, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	// The read says whether the pipeline has a canary, so that a trigger does not ask in a statement of its own.
	var noCanary bool
	pipeline, err := scanPipelineWith(q.db.QueryRow(ctx, `SELECT `+pipelineColumns+`,
		NOT EXISTS (SELECT 1 FROM canary_deployments c WHERE c.project_id = pipelines.project_id AND c.pipeline_id = pipelines.id)
		FROM pipelines
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), id, projectID), &noCanary)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get pipeline: %w", err)
	}
	pipeline.NoCanary = noCanary
	return pipeline, nil
}

// GetPipelineRunScoped is GetPipelineRun for a pipeline run of the project.
func (q *Queries) GetPipelineRunScoped(ctx context.Context, scope ProjectScope, id string) (*domain.PipelineRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetPipelineRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get pipeline run: %w", err)
	}
	run, err := scanPipelineRun(q.db.QueryRow(ctx, pipelineRunSelect+`
		  AND r.id = $1 AND r.project_id = $2 AND `+liveProject("$2"), id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrPipelineRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get pipeline run: %w", err)
	}
	return run, nil
}

// GetWebhookSubscriptionScoped is GetWebhookSubscription for a subscription of
// the project. The row carries the signing secret.
func (q *Queries) GetWebhookSubscriptionScoped(ctx context.Context, scope ProjectScope, id string) (*domain.WebhookSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWebhookSubscriptionScoped")
	defer span.End()

	sub, err := q.getWebhookSubscription(ctx, scope, id, "")
	if err != nil {
		return nil, fmt.Errorf("get webhook subscription: %w", err)
	}
	return sub, nil
}

// LockWebhookSubscription is GetWebhookSubscriptionScoped that also keeps other
// writes off the subscription until the transaction ends, for a change that
// depends on what the subscription is.
func (q *Queries) LockWebhookSubscription(ctx context.Context, scope ProjectScope, id string) (*domain.WebhookSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.LockWebhookSubscription")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("lock webhook subscription: %w", err)
	}
	sub, err := q.getWebhookSubscription(ctx, scope, id, " FOR UPDATE")
	if err != nil {
		return nil, fmt.Errorf("lock webhook subscription: %w", err)
	}
	return sub, nil
}

func (q *Queries) getWebhookSubscription(ctx context.Context, scope ProjectScope, id, lock string) (*domain.WebhookSubscription, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, err
	}
	sub, err := scanWebhookSubscriptionByID(q.db.QueryRow(ctx, webhookSubscriptionSelect+`
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2")+lock, id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWebhookSubscriptionNotFound
	}
	return sub, err
}
