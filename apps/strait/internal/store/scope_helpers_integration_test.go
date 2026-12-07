//go:build integration

package store_test

import (
	"context"

	"strait/internal/store"
)

func scopedProject(projectID string) store.ProjectScope {
	scope, err := store.NewProjectScope(projectID)
	if err != nil {
		panic(err)
	}
	return scope
}

func scopedOrg(ctx context.Context, q *store.Queries, orgID string) store.OrgScope {
	scope, err := q.ResolveOrgScope(ctx, orgID)
	if err != nil {
		panic(err)
	}
	return scope
}

func scopedSystem() store.SystemScope {
	return store.NewSystemScope("store_integration_test")
}
