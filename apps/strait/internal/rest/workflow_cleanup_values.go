package rest

import (
	"context"

	"strait/internal/store"
)

// workflowCleanupParents finds the parent of a cleanup run.
type workflowCleanupParents interface {
	GetWorkflowCleanupParent(ctx context.Context, scope store.TenantScope, runID string) (store.WorkflowCleanupParent, error)
}

// cleanupValueReader returns the parent of a cleanup run as the reader of its values. A cleanup run reads the values
// of the run whose cleanups it carries out, of that run only, in its own project and environment.
func (s *Server) cleanupValueReader(ctx context.Context, reader store.ValueOwner) (store.ValueOwner, bool) {
	parents, ok := s.store.(workflowCleanupParents)
	if !ok || reader.Kind != store.ValueOwnerRun {
		return store.ValueOwner{}, false
	}
	scope, err := requestScopeIn(ctx, reader.ProjectID)
	if err != nil {
		return store.ValueOwner{}, false
	}
	parent, err := parents.GetWorkflowCleanupParent(ctx, scope, reader.ID)
	if err != nil {
		return store.ValueOwner{}, false
	}
	return store.RunValueOwner(reader.ProjectID, parent.RunID), true
}
