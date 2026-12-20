package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

type ListBatchOperationsInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}
type ListBatchOperationsOutput struct{ Body Page[domain.BatchOperation] }

func (s *Server) handleListBatchOperations(ctx context.Context, input *ListBatchOperationsInput) (*ListBatchOperationsOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	ops, err := s.batchOperationStore().ListBatchOperations(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list batch operations", err)
	}
	return &ListBatchOperationsOutput{Body: paginatedResult(ops, limit, func(op domain.BatchOperation) string { return rowCursor(op.CreatedAt, op.ID) })}, nil
}

type GetBatchOperationInput struct {
	BatchID string `path:"bulk_trigger_id"`
}
type GetBatchOperationOutput struct{ Body *domain.BatchOperation }

func (s *Server) handleGetBatchOperation(ctx context.Context, input *GetBatchOperationInput) (*GetBatchOperationOutput, error) {
	scope, err := requestTenantScope(ctx)
	if err != nil {
		return nil, err
	}
	op, err := s.batchOperationStore().GetBatchOperation(ctx, scope, input.BatchID)
	if err != nil {
		return nil, lookupError(err, store.ErrBatchOperationNotFound, "batch operation not found", "failed to get batch operation")
	}
	return &GetBatchOperationOutput{Body: op}, nil
}
