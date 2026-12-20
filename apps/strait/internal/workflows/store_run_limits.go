package workflows

import (
	"context"

	"strait/internal/store"
)

// StoreRunLimits reads the limits of a project from the settings in the database, for a LimitsCache.
func StoreRunLimits(q *store.Queries) RunLimitsReader { return storeRunLimits{q} }

type storeRunLimits struct{ q *store.Queries }

var (
	_ RunLimitsReader = storeRunLimits{}
	_ BranchCounter   = (*store.Queries)(nil)
)

func (s storeRunLimits) WorkflowRunLimits(ctx context.Context, scope store.ProjectScope) (RunLimits, error) {
	limits, err := s.q.WorkflowRunLimits(ctx, scope)
	if err != nil {
		return RunLimits{}, err
	}
	return RunLimits{Steps: limits.Steps, Branches: limits.Branches}, nil
}
