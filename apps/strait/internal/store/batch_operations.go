package store

import (
	"context"
	"errors"
	"fmt"

	"strait/internal/domain"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel"
)

func (q *Queries) CreateBatchOperation(ctx context.Context, op *domain.BatchOperation) error {
	q = q.forRecord(ctx, op.ProjectID)
	ctx, span := otel.Tracer("strait").Start(ctx, "store.CreateBatchOperation")
	defer span.End()

	_, err := q.db.Exec(ctx, `
		INSERT INTO batch_operations (id, project_id, environment_id, job_id, item_count, created_by)
		VALUES ($1, $2, (SELECT j.environment_id FROM jobs j WHERE j.id = $3), $3, $4, $5)
	`, op.ID, op.ProjectID, op.JobID, op.ItemCount, op.CreatedBy)
	if err != nil {
		return fmt.Errorf("create batch operation: %w", err)
	}
	return nil
}

// ErrBatchOperationNotFound is returned when the scope has no such batch
// operation.
var ErrBatchOperationNotFound = errors.New("batch operation not found")

// FinalizeBatchOperation records how many runs a batch operation of the scope
// created.
func (q *Queries) FinalizeBatchOperation(ctx context.Context, scope ProjectScope, batchID string, createdCount int) error {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.FinalizeBatchOperation")
	defer span.End()

	q, projectID, _, err := q.forWrite(ctx, scope)
	if err != nil {
		return fmt.Errorf("finalize batch operation: %w", err)
	}
	_, err = q.db.Exec(ctx, `
		UPDATE batch_operations
		SET created_count = $2, finished_at = NOW()
		WHERE id = $1 AND project_id = $3
	`, batchID, createdCount, projectID)
	if err != nil {
		return fmt.Errorf("finalize batch operation: %w", err)
	}
	return nil
}

// GetBatchOperation returns one batch operation of the scope.
func (q *Queries) GetBatchOperation(ctx context.Context, scope TenantScope, batchID string) (*domain.BatchOperation, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.GetBatchOperation")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("get batch operation: %w", err)
	}

	var op domain.BatchOperation
	args := sqlArgs{batchID, projectID}
	err = q.db.QueryRow(ctx, `
		SELECT id, project_id, job_id, item_count, created_count, created_by, created_at, finished_at
		FROM batch_operations
		WHERE id = $1 AND project_id = $2 AND `+liveProject("$2")+inEnvironment(&args, "environment_id", environmentID), args...).Scan(
		&op.ID, &op.ProjectID, &op.JobID, &op.ItemCount,
		&op.CreatedCount, &op.CreatedBy, &op.CreatedAt, &op.FinishedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrBatchOperationNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("get batch operation: %w", err)
	}
	return &op, nil
}

// ListBatchOperations lists the batch operations of the scope, newest first.
func (q *Queries) ListBatchOperations(ctx context.Context, scope TenantScope, limit int, cursor *domain.PageCursor) ([]domain.BatchOperation, error) {
	ctx, span := otel.Tracer("strait").Start(ctx, "store.ListBatchOperations")
	defer span.End()

	projectID, environmentID, err := bindScope(scope)
	if err != nil {
		return nil, fmt.Errorf("list batch operations: %w", err)
	}

	args := sqlArgs{projectID}
	query := `SELECT id, project_id, job_id, item_count, created_count, created_by, created_at, finished_at
		FROM batch_operations WHERE project_id = $1 AND ` + liveProject("$1") + inEnvironment(&args, "environment_id", environmentID)

	query += keysetAfter(&args, cursor, "created_at", "id", newestFirst)
	query += keysetOrder("created_at", "id", newestFirst) + " LIMIT " + args.add(limit)

	rows, err := q.db.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list batch operations: %w", err)
	}
	defer rows.Close()

	var ops []domain.BatchOperation
	for rows.Next() {
		var op domain.BatchOperation
		if err := rows.Scan(&op.ID, &op.ProjectID, &op.JobID, &op.ItemCount,
			&op.CreatedCount, &op.CreatedBy, &op.CreatedAt, &op.FinishedAt); err != nil {
			return nil, fmt.Errorf("list batch operations scan: %w", err)
		}
		ops = append(ops, op)
	}
	return ops, rows.Err()
}
