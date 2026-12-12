package api

import (
	"context"
	"errors"

	"github.com/danielgtaylor/huma/v2"

	"strait/internal/domain"
	"strait/internal/store"
)

// workflowDeadLetterScope is the scope of the caller's dead letters. They belong
// to the whole project, so a key bound to one environment is refused.
func workflowDeadLetterScope(ctx context.Context) (store.ProjectScope, error) {
	if environmentIDFromContext(ctx) != "" {
		return store.ProjectScope{}, huma.Error403Forbidden(
			"workflow dead letters are project-wide; use a key that is not bound to an environment")
	}
	return requestProjectScope(projectIDFromContext(ctx))
}

// ListWorkflowDeadLettersInput is the typed input for listing dead letters.
type ListWorkflowDeadLettersInput struct {
	Limit  string `query:"limit"`
	Cursor string `query:"cursor"`
}

// ListWorkflowDeadLettersOutput is a page of dead letters, newest first.
type ListWorkflowDeadLettersOutput struct{ Body PaginatedResponse }

func (s *Server) handleListWorkflowDeadLetters(ctx context.Context, input *ListWorkflowDeadLettersInput) (*ListWorkflowDeadLettersOutput, error) {
	scope, err := workflowDeadLetterScope(ctx)
	if err != nil {
		return nil, err
	}
	limit, cursor, err := parsePaginationFromStrings(input.Limit, input.Cursor)
	if err != nil {
		return nil, huma.Error400BadRequest(err.Error())
	}
	page, err := s.workflowRunStore().ListWorkflowDeadLetters(ctx, scope, limit+1, cursor)
	if err != nil {
		return nil, internalError("failed to list workflow dead letters", err)
	}
	return &ListWorkflowDeadLettersOutput{Body: paginatedResult(page, limit, func(letter domain.WorkflowDeadLetter) string {
		return rowCursor(letter.DeadAt, letter.ID)
	})}, nil
}

// ReplayWorkflowDeadLetterInput names the dead letter to replay.
type ReplayWorkflowDeadLetterInput struct {
	DeadLetterID string `path:"deadLetterID"`
}

// ReplayWorkflowDeadLetterOutput is the dead letter that was replayed.
type ReplayWorkflowDeadLetterOutput struct{ Body *domain.WorkflowDeadLetter }

func (s *Server) handleReplayWorkflowDeadLetter(ctx context.Context, input *ReplayWorkflowDeadLetterInput) (*ReplayWorkflowDeadLetterOutput, error) {
	scope, err := workflowDeadLetterScope(ctx)
	if err != nil {
		return nil, err
	}
	letter, err := s.workflowRunStore().ReplayWorkflowDeadLetter(ctx, scope, input.DeadLetterID)
	if errors.Is(err, store.ErrWorkflowDeadLetterNotFound) {
		return nil, huma.Error404NotFound("workflow dead letter not found")
	}
	if err != nil {
		return nil, internalError("failed to replay workflow dead letter", err)
	}
	s.emitAuditEvent(ctx, domain.AuditActionWorkflowDeadLetterReplayed, "workflow_dead_letter", letter.ID, map[string]any{
		"kind":             letter.Kind,
		"subject_id":       letter.SubjectID,
		fieldWorkflowRunID: letter.WorkflowRunID,
	})
	return &ReplayWorkflowDeadLetterOutput{Body: letter}, nil
}
