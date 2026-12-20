//go:build integration

package access_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

type accessFixture struct {
	db *testutil.TestDB
	q  *store.Queries
}

func newAccessFixture(t *testing.T) accessFixture {
	t.Helper()
	db, err := testutil.SetupSharedTestDB(t.Context(), "../../migrations", "access")
	require.NoError(t, err)
	t.Cleanup(func() { db.Cleanup(context.Background()) })
	return accessFixture{db: db, q: store.New(db.Pool)}
}

// project creates a project with its standard roles in an organization of its
// own unless orgID names one.
func (f accessFixture) project(t *testing.T, orgID string) (*domain.Project, store.ProjectScope) {
	t.Helper()
	project := &domain.Project{OrgID: orgID, Name: "access " + testutil.ID(t.Name())}
	_, err := f.q.ProvisionProject(t.Context(), project, nil)
	require.NoError(t, err)
	scope, err := store.NewProjectScope(project.ID)
	require.NoError(t, err)
	return project, scope
}

func (f accessFixture) member(t *testing.T, orgID string, users ...string) {
	t.Helper()
	org, err := f.q.ResolveOrgScope(t.Context(), orgID)
	require.NoError(t, err)
	for _, user := range users {
		require.NoError(t, f.q.AddOrgMember(t.Context(), org, user, domain.OrgRoleMember, time.Now()))
	}
}

func (f accessFixture) roleID(t *testing.T, projectID, name string) string {
	t.Helper()
	var id string
	require.NoError(t, f.db.Pool.QueryRow(t.Context(),
		`SELECT id::text FROM project_roles WHERE project_id = $1 AND name = $2`, projectID, name).Scan(&id))
	return id
}

func (f accessFixture) count(t *testing.T, query string, args ...any) int {
	t.Helper()
	var n int
	require.NoError(t, f.db.Pool.QueryRow(t.Context(), query, args...).Scan(&n))
	return n
}
