package rest

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// pipelineDeadLetterScope is the scope of the caller's dead letters. They belong
// to the whole project, so a key bound to one environment is refused.
func pipelineDeadLetterScope(ctx context.Context) (store.ProjectScope, error) {
	if environmentIDFromContext(ctx) != "" {
		return store.ProjectScope{}, huma.Error403Forbidden(
			"pipeline dead letters are project-wide; use a key that is not bound to an environment")
	}
	return requestProjectScope(projectIDFromContext(ctx))
}

// ListPipelineDeadLettersInput is the typed input for listing dead letters.
type ListPipelineDeadLettersInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListPipelineDeadLettersOutput is a page of dead letters, newest first.
type ListPipelineDeadLettersOutput struct {
	Body Page[domain.PipelineDeadLetter]
}

func (s *Server) handleListPipelineDeadLetters(ctx context.Context, input *ListPipelineDeadLettersInput) (*ListPipelineDeadLettersOutput, error) {
	scope, err := pipelineDeadLetterScope(ctx)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	page, err := s.pipelineRunStore().ListPipelineDeadLetters(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list pipeline dead letters", err)
	}
	return &ListPipelineDeadLettersOutput{Body: paginatedResult(page, limit, func(letter domain.PipelineDeadLetter) string {
		return rowCursor(letter.DeadAt, letter.ID)
	})}, nil
}

// ReplayPipelineDeadLetterInput names the dead letter to replay.
type ReplayPipelineDeadLetterInput struct {
	DeadLetterID string `path:"pipeline_dead_letter_id"`
}

// ReplayPipelineDeadLetterOutput is the dead letter that was replayed.
type ReplayPipelineDeadLetterOutput struct{ Body *domain.PipelineDeadLetter }

func (s *Server) handleReplayPipelineDeadLetter(ctx context.Context, input *ReplayPipelineDeadLetterInput) (*ReplayPipelineDeadLetterOutput, error) {
	scope, err := pipelineDeadLetterScope(ctx)
	if err != nil {
		return nil, err
	}
	letter, err := s.pipelineRunStore().ReplayPipelineDeadLetter(ctx, scope, input.DeadLetterID)
	if errors.Is(err, store.ErrPipelineDeadLetterNotFound) {
		return nil, huma.Error404NotFound("pipeline dead letter not found")
	}
	if err != nil {
		return nil, internalError("failed to replay pipeline dead letter", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionPipelineDeadLetterReplayed, "pipeline_dead_letter", letter.ID, map[string]any{
		"kind":             letter.Kind,
		"subject_id":       letter.SubjectID,
		fieldPipelineRunID: letter.PipelineRunID,
	})
	return &ReplayPipelineDeadLetterOutput{Body: letter}, nil
}
