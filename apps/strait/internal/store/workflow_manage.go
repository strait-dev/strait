package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/domain"
)

// ErrWorkflowVersionNotFound means the workflow has no such version, or the scope no such workflow.
var ErrWorkflowVersionNotFound = errors.New("workflow version not found")

// WorkflowFilter narrows a list of workflows. Nil fields do not.
type WorkflowFilter struct {
	Enabled  *bool
	Archived *bool
	Limit    int
	Cursor   *domain.PageCursor
}

// ListWorkflows returns the workflows of the scope, newest first, each with its settings and its current
// version, as GetWorkflow reads them. Disabled and archived ones are among them.
func (q *Queries) ListWorkflows(ctx context.Context, scope TenantScope, filter WorkflowFilter) ([]domain.Workflow, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflows")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	args := sqlArgs{projectID}
	query := workflowSelect + `
		WHERE w.project_id = $1::uuid AND ` + liveProject("$1") + inEnvironment(&args, "w.environment_id", environmentID)
	if filter.Enabled != nil {
		query += " AND w.enabled = " + args.add(*filter.Enabled)
	}
	if filter.Archived != nil {
		query += " AND (w.archived_at IS NOT NULL) = " + args.add(*filter.Archived)
	}
	query += keysetAfter(&args, filter.Cursor, "w.created_at", "w.id", newestFirst)
	query += keysetOrder("w.created_at", "w.id", newestFirst) + " LIMIT " + args.add(filter.Limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	workflows, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.Workflow, error) { return scanWorkflow(row) })
	if err != nil {
		return nil, fmt.Errorf("list workflows: %w", err)
	}
	return workflows, nil
}

// SetWorkflowEnabled turns a workflow on or off. A workflow that is off takes no trigger and its schedules do
// not fire; its runs go on. It reports false, and changes nothing, when the workflow is so already.
func (q *Queries) SetWorkflowEnabled(ctx context.Context, scope TenantScope, workflowID string, enabled bool) (w *domain.Workflow, changed bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetWorkflowEnabled")
	defer span.End()

	w, changed, err = q.changeWorkflow(ctx, scope, workflowID, `enabled = $3`, `enabled <> $3`, enabled)
	if err != nil {
		return nil, false, fmt.Errorf("set workflow enabled: %w", err)
	}
	return w, changed, nil
}

// SetWorkflowArchived archives a workflow or takes it back. An archived workflow takes no trigger and its
// schedules do not fire, until it is taken back or its code is registered again; its runs go on. It reports
// false, and changes nothing, when the workflow is so already.
func (q *Queries) SetWorkflowArchived(ctx context.Context, scope TenantScope, workflowID string, archived bool) (w *domain.Workflow, changed bool, err error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.SetWorkflowArchived")
	defer span.End()

	w, changed, err = q.changeWorkflow(ctx, scope, workflowID,
		`archived_at = CASE WHEN $3::boolean THEN now() END`, `(archived_at IS NOT NULL) <> $3::boolean`, archived)
	if err != nil {
		return nil, false, fmt.Errorf("set workflow archived: %w", err)
	}
	return w, changed, nil
}

// changeWorkflow runs one update of a workflow. The database arms or disarms its schedules in the same
// statement, after the row of the workflow is locked.
func (q *Queries) changeWorkflow(ctx context.Context, scope TenantScope, workflowID, set, differs string, value bool) (w *domain.Workflow, changed bool, err error) {
	if _, err := uuid.Parse(workflowID); err != nil {
		return nil, false, ErrWorkflowNotFound
	}
	q, projectID, environmentID, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, false, err
	}
	err = q.changeConfig(ctx, projectID, func(ctx context.Context, q *Queries) error {
		args := sqlArgs{projectID, workflowID, value}
		tag, err := q.db.Exec(ctx, `
			UPDATE workflows SET `+set+`, updated_at = now()
			WHERE project_id = $1 AND id = $2 AND `+differs+` AND `+liveProject("$1")+
			inEnvironment(&args, "environment_id", environmentID), args...)
		if err != nil {
			return err
		}
		changed = tag.RowsAffected() > 0
		w, err = q.GetWorkflow(ctx, scope, workflowID, "")
		return err
	})
	if err != nil {
		return nil, false, err
	}
	return w, changed, nil
}

// workflowVersionSelect is a version v and the address it runs at, as scanWorkflowVersion reads them.
const workflowVersionSelect = `
		SELECT v.id::text, v.workflow_id::text, v.code_version, v.name, v.description, v.input_schema::text, v.retry::text,
			v.max_attempts, COALESCE(v.budget_ms, 0), COALESCE(v.timeout_ms, 0), COALESCE(v.run_timeout_ms, 0), v.definition_hash,
			v.dispatch_mode, COALESCE(v.endpoint_id::text, ''), COALESCE(e.url, ''), v.queue_name, v.protocol_version,
			COALESCE(v.sdk_name, ''), COALESCE(v.sdk_version, ''), v.created_at
		FROM workflow_versions v
		JOIN workflows w ON w.project_id = v.project_id AND w.id = v.workflow_id
		LEFT JOIN workflow_endpoints e ON e.project_id = v.project_id AND e.id = v.endpoint_id
		WHERE v.project_id = $1::uuid AND v.workflow_id = $2::uuid`

func scanWorkflowVersion(row pgx.Row) (domain.WorkflowVersion, error) {
	var v domain.WorkflowVersion
	var schema, retry *string
	var budget, timeout, runTimeout int64
	var hash []byte
	if err := row.Scan(&v.ID, &v.WorkflowID, &v.CodeVersion, &v.Definition.Name, &v.Definition.Description, &schema, &retry,
		&v.Definition.MaxAttempts, &budget, &timeout, &runTimeout, &hash, &v.Target.Mode, &v.Target.EndpointID, &v.Target.URL,
		&v.Target.Queue, &v.Protocol, &v.SDKName, &v.SDKVersion, &v.CreatedAt); err != nil {
		return domain.WorkflowVersion{}, err
	}
	if schema != nil {
		v.Definition.InputSchema = json.RawMessage(*schema)
	}
	if retry != nil {
		v.Definition.Retry = json.RawMessage(*retry)
	}
	v.Definition.Budget = time.Duration(budget) * time.Millisecond
	v.Definition.Timeout = time.Duration(timeout) * time.Millisecond
	v.Definition.RunTimeout = time.Duration(runTimeout) * time.Millisecond
	copy(v.Hash[:], hash)
	return v, nil
}

// ListWorkflowVersions returns the code versions of a workflow of the scope, newest first, or
// ErrWorkflowNotFound. They carry no secret.
func (q *Queries) ListWorkflowVersions(ctx context.Context, scope TenantScope, workflowID string, limit int, cursor *domain.PageCursor) ([]domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListWorkflowVersions")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list workflow versions: %w", err)
	}
	// Without its workflow an empty page could also mean that there is none.
	if _, err := q.GetWorkflow(ctx, scope, workflowID, ""); err != nil {
		return nil, fmt.Errorf("list workflow versions: %w", err)
	}
	args := sqlArgs{projectID, workflowID}
	query := workflowVersionSelect + inEnvironment(&args, "w.environment_id", environmentID) +
		keysetAfter(&args, cursor, "v.created_at", "v.id", newestFirst) +
		keysetOrder("v.created_at", "v.id", newestFirst) + " LIMIT " + args.add(limit)
	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list workflow versions: %w", err)
	}
	versions, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (domain.WorkflowVersion, error) { return scanWorkflowVersion(row) })
	if err != nil {
		return nil, fmt.Errorf("list workflow versions: %w", err)
	}
	return versions, nil
}

// GetWorkflowVersion returns one code version of a workflow of the scope, or ErrWorkflowVersionNotFound.
func (q *Queries) GetWorkflowVersion(ctx context.Context, scope TenantScope, workflowID, versionID string) (*domain.WorkflowVersion, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetWorkflowVersion")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get workflow version: %w", err)
	}
	for _, id := range []string{workflowID, versionID} {
		if _, err := uuid.Parse(id); err != nil {
			return nil, ErrWorkflowVersionNotFound
		}
	}
	args := sqlArgs{projectID, workflowID, versionID}
	version, err := scanWorkflowVersion(q.db.QueryRow(ctx, workflowVersionSelect+` AND v.id = $3::uuid AND `+liveProject("$1")+
		inEnvironment(&args, "w.environment_id", environmentID), args...))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrWorkflowVersionNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow version: %w", err)
	}
	return &version, nil
}
