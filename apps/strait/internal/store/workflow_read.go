package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// GetWorkflow returns one workflow of the scope with its settings and its current version, or ErrWorkflowNotFound.
// workflowID or slug names it, as for a trigger: an id is looked up in every environment the scope reaches, a slug
// in the environment of the scope only. The current version carries no secret.
func (q *Queries) GetWorkflow(ctx context.Context, scope TenantScope, workflowID, slug string) (*domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflow")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	args := sqlArgs{projectID}
	var match string
	switch {
	case workflowID != "":
		if _, err := uuid.Parse(workflowID); err != nil {
			return nil, ErrWorkflowNotFound
		}
		match = "w.id = " + args.add(workflowID) + "::uuid" + inEnvironment(&args, "w.environment_id", environmentID)
	case slug != "":
		match = "w.slug = " + args.add(slug) + " AND " + exactEnvironment(&args, "w.environment_id", environmentID)
	default:
		return nil, ErrWorkflowNotFound
	}
	w, err := scanWorkflow(q.db.QueryRow(ctx, workflowSelect+`
		WHERE w.project_id = $1::uuid AND `+match+` AND `+liveProject("$1"), args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkflowNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return &w, nil
}

// workflowSelect is a workflow w with its current version and the address of that, as scanWorkflow reads them.
const workflowSelect = `
		SELECT w.id::text, w.project_id::text, COALESCE(w.environment_id::text, ''), w.slug, w.enabled, w.version_gone_policy,
			COALESCE(w.max_concurrency, 0), COALESCE(w.max_concurrency_per_key, 0), w.archived_at, w.created_at, w.updated_at,
			COALESCE(v.id::text, ''), COALESCE(v.code_version, ''), COALESCE(v.name, ''), COALESCE(v.description, ''),
			COALESCE(v.dispatch_mode, ''), COALESCE(e.url, ''), COALESCE(v.queue_name, ''), COALESCE(v.created_at, w.created_at)
		FROM workflows w
		LEFT JOIN workflow_versions v ON v.project_id = w.project_id AND v.id = w.current_version_id
		LEFT JOIN workflow_endpoints e ON e.project_id = v.project_id AND e.id = v.endpoint_id`

func scanWorkflow(row pgx.Row) (domain.Workflow, error) {
	var w domain.Workflow
	if err := row.Scan(&w.ID, &w.ProjectID, &w.EnvironmentID, &w.Slug, &w.Enabled, &w.VersionGone,
		&w.MaxConcurrency, &w.MaxConcurrencyPerKey, &w.ArchivedAt, &w.CreatedAt, &w.UpdatedAt, &w.Current.ID,
		&w.Current.CodeVersion, &w.Current.Definition.Name, &w.Current.Definition.Description, &w.Current.Target.Mode,
		&w.Current.Target.URL, &w.Current.Target.Queue, &w.Current.CreatedAt); err != nil {
		return domain.Workflow{}, err
	}
	w.Current.WorkflowID = w.ID
	return w, nil
}
