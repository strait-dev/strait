package rest

import (
	"context"

	"strait/internal/domain"
	"strait/internal/store"
)

// ListPipelineDeadLetters and ReplayPipelineDeadLetter keep APIStoreMock an
// APIStore without regenerating moq. No test stubs them: the routes are proved
// against the real store.
func (mock *APIStoreMock) ListPipelineDeadLetters(context.Context, store.ProjectScope, int, *domain.PageCursor) ([]domain.PipelineDeadLetter, error) {
	return nil, nil
}

func (mock *APIStoreMock) ReplayPipelineDeadLetter(context.Context, store.ProjectScope, string) (*domain.PipelineDeadLetter, error) {
	return nil, store.ErrPipelineDeadLetterNotFound
}
