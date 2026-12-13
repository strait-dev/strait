//go:build integration

package store_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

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

func scopedProjectEnvironment(t *testing.T, projectID, environmentID string) store.Scope {
	t.Helper()
	scope, err := store.NewScope(projectID, environmentID)
	require.NoError(t, err)
	return scope
}
