package api

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// ListWorkflowDeadLetters and ReplayWorkflowDeadLetter keep APIStoreMock an
// APIStore without regenerating moq. No test stubs them: the routes are proved
// against the real store.
func (mock *APIStoreMock) ListWorkflowDeadLetters(context.Context, store.ProjectScope, int, *domain.PageCursor) ([]domain.WorkflowDeadLetter, error) {
	return nil, nil
}

func (mock *APIStoreMock) ReplayWorkflowDeadLetter(context.Context, store.ProjectScope, string) (*domain.WorkflowDeadLetter, error) {
	return nil, store.ErrWorkflowDeadLetterNotFound
}
