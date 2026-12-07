package store

import (
	"context"
	"fmt"
	"time"

	"strait/internal/domain"

	"go.opentelemetry.io/otel"
)

// The run calls a request makes on behalf of a tenant. A run outside the scope is ErrRunNotFound,
// the same answer as a run that does not exist. A run's project and environment never change after
// its insert, so proving the scope in one statement and acting in the next cannot be raced into
// another tenant.

// runsInScope returns the ids among ids that name runs of the scope.
func (q *Queries) runsInScope(ctx context.Context, scope TenantScope, ids []string) (map[string]bool, error) {
	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return nil, err
	}
	rows, err := q.db.Query(ctx, `
		SELECT id::text FROM runs
		WHERE id = ANY($1::uuid[]) AND project_id = $2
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

	if err := q.requireRunsInScope(ctx, scope, id); err != nil {
		return nil, fmt.Errorf("get run: %w", err)
	}
	return q.GetRun(ctx, id)
}

// ListRunsScoped lists the runs of the scope, newest first.
func (q *Queries) ListRunsScoped(ctx context.Context, scope TenantScope, limit int, cursor *time.Time) ([]domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListRunsScoped")
	defer span.End()

	projectID, environmentID, err := bindScope(ctx, scope)
	if err != nil {
		return nil, fmt.Errorf("list runs: %w", err)
	}
	return q.queryRuns(ctx, "list runs", `
		SELECT `+runSelectColumns()+` FROM runs r
		WHERE r.project_id = $1
		  AND ($2::text = '' OR r.environment_id = NULLIF($2::text, '')::uuid)
		  AND ($3::timestamptz IS NULL OR r.created_at < $3::timestamptz)
		  AND `+liveProject("$1")+`
		ORDER BY r.created_at DESC LIMIT $4`, projectID, environmentID, cursor, limit)
}

// UpdateRunStatusScoped is UpdateRunStatus for a run of the scope; a cancel is a move to canceled.
func (q *Queries) UpdateRunStatusScoped(ctx context.Context, scope TenantScope, id string, from, to domain.RunStateName, fields map[string]any) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.UpdateRunStatusScoped")
	defer span.End()

	if err := q.requireRunsInScope(ctx, scope, id); err != nil {
		return fmt.Errorf("update run status: %w", err)
	}
	return q.updateRunStatus(ctx, id, from, to, fields)
}

// BulkCancelRunsScoped cancels the listed runs of the scope. It refuses the whole list when any id
// is outside the scope, so nothing is written for a caller that names another tenant's run.
func (q *Queries) BulkCancelRunsScoped(ctx context.Context, scope TenantScope, ids []string, finishedAt time.Time, reason string) ([]BulkCancelResult, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.BulkCancelRunsScoped")
	defer span.End()

	if len(ids) == 0 {
		return nil, nil
	}
	if err := q.requireRunsInScope(ctx, scope, ids...); err != nil {
		return nil, fmt.Errorf("bulk cancel runs: %w", err)
	}
	return q.BulkCancelRuns(ctx, ids, finishedAt, reason)
}

// ReplayDeadLetterRunScoped is ReplayDeadLetterRun for a run of the scope.
func (q *Queries) ReplayDeadLetterRunScoped(ctx context.Context, scope TenantScope, id string) (*domain.JobRun, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ReplayDeadLetterRunScoped")
	defer span.End()

	if err := q.requireRunsInScope(ctx, scope, id); err != nil {
		return nil, fmt.Errorf("replay dead letter run: %w", err)
	}
	return q.ReplayDeadLetterRun(ctx, id)
}

// MarkRunReplayedScoped records a replay link between two runs of the scope.
func (q *Queries) MarkRunReplayedScoped(ctx context.Context, scope TenantScope, originalRunID, replayedByRunID string) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.MarkRunReplayedScoped")
	defer span.End()

	if err := q.requireRunsInScope(ctx, scope, originalRunID, replayedByRunID); err != nil {
		return fmt.Errorf("mark run replayed: %w", err)
	}
	return q.MarkRunReplayed(ctx, originalRunID, replayedByRunID)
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
