package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"

	"strait/internal/dbscan"
	"strait/internal/domain"
)

// The run calls a request makes on behalf of a tenant. A run outside the scope is ErrRunNotFound,
// the same answer as a run that does not exist. A run's project and environment never change after
// its insert, so proving the scope in one statement and acting in the next cannot be raced into
// another tenant. A pipeline run is not found either: it has calls of its own.

// runTenant keeps a run move inside one scope, in the statement that moves it.
type runTenant struct {
	scope         TenantScope
	projectID     string
	environmentID string
}

func bindRunTenant(_ context.Context, scope TenantScope) (*runTenant, error) {
	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, err
	}
	return &runTenant{scope: scope, projectID: projectID, environmentID: environmentID}, nil
}

// requireRunInTenant runs after a scoped move matched nothing, so that a run outside the scope is
// not found instead of a conflict or a repeat of the move.
func (q *Queries) requireRunInTenant(ctx context.Context, id string, within *runTenant) error {
	if within == nil {
		return nil
	}
	return q.requireRunsInScope(ctx, within.scope, id)
}

// runsInScope returns the ids among ids that name runs of the scope.
func (q *Queries) runsInScope(ctx context.Context, scope TenantScope, ids []string) (map[string]bool, error) {
	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, err
	}
	rows, err := q.db.Query(ctx, `
		SELECT id::text FROM runs
		WHERE id = ANY($1::uuid[]) AND project_id = $2 AND kind <> 'pipeline'
		  AND ($3::text = '' OR environment_id = NULLIF($3::text, '')::uuid)
		  AND `+liveProject("$2"), ids, projectID, environmentID)
	if err != nil {
		return nil, fmt.Errorf("runs in scope: %w", err)
	}
	defer rows.Close()

	found := make(map[string]bool, len(ids))
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("runs in scope scan: %w", err)
		}
		found[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("runs in scope rows: %w", err)
	}
	return found, nil
}

func (q *Queries) requireRunsInScope(ctx context.Context, scope TenantScope, ids ...string) error {
	found, err := q.runsInScope(ctx, scope, ids)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if !found[id] {
			return fmt.Errorf("%w: %s", ErrRunNotFound, id)
		}
	}
	return nil
}

// GetRunScoped is GetRun for a run of the scope.
func (q *Queries) GetRunScoped(ctx context.Context, scope TenantScope, id string) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get run: %w", err)
	}
	run, err := dbscan.ScanRun(q.db.QueryRow(ctx, `
		SELECT `+runSelectColumns()+` FROM runs r
		WHERE r.id = $1 AND r.project_id = $2 AND r.kind <> 'pipeline'
		  AND ($3::text = '' OR r.environment_id = NULLIF($3::text, '')::uuid)
		  AND `+liveProject("$2"), id, projectID, environmentID))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get run: %w", err)
	}
	return run, nil
}

// GetRunsByIDsScoped returns the runs of the scope among ids, keyed by id. An id outside the scope
// is absent, like one with no run.
func (q *Queries) GetRunsByIDsScoped(ctx context.Context, scope TenantScope, ids []string) (map[string]*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetRunsByIDsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get runs by ids: %w", err)
	}
	if len(ids) == 0 {
		return nil, nil //nolint:nilnil // No ids match no runs.
	}
	runs, err := q.queryRuns(ctx, "get runs by ids", `
		SELECT `+runSelectColumns()+` FROM runs r
		WHERE r.id = ANY($1::uuid[]) AND r.project_id = $2 AND r.kind <> 'pipeline'
		  AND ($3::text = '' OR r.environment_id = NULLIF($3::text, '')::uuid)
		  AND `+liveProject("$2"), ids, projectID, environmentID)
	if err != nil {
		return nil, err
	}
	found := make(map[string]*domain.JobRun, len(runs))
	for i := range runs {
		found[runs[i].ID] = &runs[i]
	}
	return found, nil
}

// ListRunsScoped lists the visible runs of the scope as summaries, newest first.
func (q *Queries) ListRunsScoped(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	args := sqlArgs{projectID, environmentID}
	query := `
		SELECT ` + runSummaryColumns() + ` FROM runs r
		WHERE r.project_id = $1 AND r.kind <> 'pipeline'
		  AND ($2::text = '' OR r.environment_id = NULLIF($2::text, '')::uuid)
		  AND ` + visibleRun + ` AND ` + liveProject("$1") +
		keysetAfter(&args, cursor, "r.created_at", "r.id", newestFirst) +
		keysetOrder("r.created_at", "r.id", newestFirst) + " LIMIT " + args.add(limit)
	return q.queryRuns(ctx, "list runs", query, args...)
}

// UpdateRunStatusScoped is UpdateRunStatus for a run of the scope; a cancel is a move to canceled.
func (q *Queries) UpdateRunStatusScoped(ctx context.Context, scope TenantScope, id string, from, to domain.RunStateName, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatusScoped")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	within, err := bindRunTenant(ctx, scope)
	if err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	return q.updateRunStatus(ctx, id, from, to, fields, within)
}

// BulkCancelRunsScoped cancels the listed runs of the scope. It refuses the whole list when any id
// is outside the scope, so nothing is written for a caller that names another tenant's run.
func (q *Queries) BulkCancelRunsScoped(ctx context.Context, scope TenantScope, ids []string, finishedAt time.Time, reason string) ([]BulkCancelResult, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BulkCancelRunsScoped")
	defer span.End()

	q, _, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("bulk cancel runs: %w", err)
	}

	if len(ids) == 0 {
		return nil, nil
	}
	if err := q.requireRunsInScope(ctx, scope, ids...); err != nil {
		return nil, fmt.Errorf("bulk cancel runs: %w", err)
	}
	return q.BulkCancelRuns(ctx, ids, finishedAt, reason)
}

// GetDebugBundleScoped is GetDebugBundle for a run of the scope.
func (q *Queries) GetDebugBundleScoped(ctx context.Context, scope TenantScope, id string) (*domain.DebugBundle, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetDebugBundleScoped")
	defer span.End()

	if err := q.requireRunsInScope(ctx, scope, id); err != nil {
		return nil, fmt.Errorf("get debug bundle: %w", err)
	}
	return q.GetDebugBundle(ctx, id)
}
