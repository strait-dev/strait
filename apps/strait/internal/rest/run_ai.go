package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

type ListRunCheckpointsInput struct {
	RunID  string `path:"run_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

type ListRunCheckpointsOutput struct {
	Body Page[domain.RunCheckpoint]
}

func (s *Server) handleListRunCheckpoints(ctx context.Context, input *ListRunCheckpointsInput) (*ListRunCheckpointsOutput, error) {
	if err := s.requireRunAccess(ctx, input.RunID); err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationParamsTyped(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	checkpoints, err := s.runDataStore().ListRunCheckpoints(ctx, input.RunID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list run checkpoints", err)
	}

	return &ListRunCheckpointsOutput{
		Body: paginatedResult(checkpoints, limit, func(cp domain.RunCheckpoint) string {
			return rowCursor(cp.CreatedAt, cp.ID)
		}),
	}, nil
}

type ListRunOutputsInput struct {
	RunID  string `path:"run_id"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

type ListRunOutputsOutput struct {
	Body Page[domain.RunOutput]
}

func (s *Server) handleListRunOutputs(ctx context.Context, input *ListRunOutputsInput) (*ListRunOutputsOutput, error) {
	if err := s.requireRunAccess(ctx, input.RunID); err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationParamsTyped(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}

	outputs, err := s.runDataStore().ListRunOutputs(ctx, input.RunID, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list run outputs", err)
	}

	return &ListRunOutputsOutput{
		Body: paginatedResult(outputs, limit, func(o domain.RunOutput) string {
			return rowCursor(o.CreatedAt, o.ID)
		}),
	}, nil
}
