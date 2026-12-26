package rest

import (
	"context"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
)

type ListRunEventsInput struct {
	RunID  string `path:"run_id"`
	Level  string `query:"level"`
	Type   string `query:"type"`
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

type ListRunEventsOutput struct {
	Body Page[domain.RunEvent]
}

func (s *Server) handleListRunEvents(ctx context.Context, input *ListRunEventsInput) (*ListRunEventsOutput, error) {
	if err := s.requireRunAccess(ctx, input.RunID); err != nil {
		return nil, err
	}

	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	events, err := s.runDataStore().ListEventsByRunFiltered(ctx, input.RunID, input.Level, input.Type, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list events", err)
	}
	return &ListRunEventsOutput{Body: paginatedResult(events, limit, func(e domain.RunEvent) string {
		return rowCursor(e.CreatedAt, e.ID)
	})}, nil
}
