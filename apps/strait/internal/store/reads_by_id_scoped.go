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

// GetWorkflowScoped is GetWorkflow for a workflow of the project.
func (q *Queries) GetWorkflowScoped(ctx context.Context, scope ProjectScope, id string) (*domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	workflow, err := scanWorkflow(q.db.QueryRow(ctx, workflowSelect+`
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkflowNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return workflow, nil
}

// GetWorkflowRunScoped is GetWorkflowRun for a workflow run of the project.
func (q *Queries) GetWorkflowRunScoped(ctx context.Context, scope ProjectScope, id string) (*domain.WorkflowRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowRunScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow run: %w", err)
	}
	run, err := scanWorkflowRun(q.db.QueryRow(ctx, workflowRunSelect+`
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkflowRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow run: %w", err)
	}
	return run, nil
}

// GetWorkflowRunsByIDsScoped is GetWorkflowRunsByIDs for workflow runs of the
// project. Duplicate, empty and unknown IDs have no entry.
func (q *Queries) GetWorkflowRunsByIDsScoped(ctx context.Context, scope ProjectScope, ids []string) (map[string]*domain.WorkflowRun, error) {
	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow runs by ids: %w", err)
	}
	return q.getWorkflowRunsByIDs(ctx, "store.GetWorkflowRunsByIDsScoped", projectID, ids)
}

// GetWebhookSubscriptionScoped is GetWebhookSubscription for a subscription of
// the project. The row carries the signing secret.
func (q *Queries) GetWebhookSubscriptionScoped(ctx context.Context, scope ProjectScope, id string) (*domain.WebhookSubscription, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWebhookSubscriptionScoped")
	defer span.End()

	projectID, _, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get webhook subscription: %w", err)
	}
	sub, err := scanWebhookSubscriptionByID(q.db.QueryRow(ctx, webhookSubscriptionSelect+`
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2"), id, projectID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWebhookSubscriptionNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get webhook subscription: %w", err)
	}
	return sub, nil
}
