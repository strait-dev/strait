package workflows

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"strait/internal/domain"
	"strait/internal/store"
)

// Get returns one workflow of the scope, named by its id or its slug as a trigger names it, or an *Error that is
// not_found. The answer carries no secret.
func (s *Service) Get(ctx context.Context, scope store.TenantScope, workflowID, slug string) (*domain.Workflow, error) {
	w, err := s.store.GetWorkflow(ctx, scope, workflowID, slug)
	if errors.Is(err, store.ErrWorkflowNotFound) {
		return nil, &Error{Code: CodeNotFound, Status: http.StatusNotFound, Message: "workflow not found"}
	}
	if err != nil {
		return nil, fmt.Errorf("get workflow: %w", err)
	}
	return w, nil
}
