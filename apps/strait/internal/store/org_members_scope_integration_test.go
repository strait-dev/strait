//go:build integration

package store_test

import (
	"context"
	"testing"

	"strait/internal/domain"
	"strait/internal/store"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Offboarding reaches every project of the organization, also when the request
// that asks for it runs in a transaction held to one of them. A removal that saw
// only that project would leave the member's grants in the others, with no error.
func TestOrgMemberRemovalReachesEveryProjectFromAScopedTransaction(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	owner := mustStore(t)
	app := appRolePool(t, ctx, pgx.QueryExecModeCacheStatement, nil)
	q := store.NewWithContextRouting(store.NewScopedPool(app, app, false))

	for _, tc := range []struct {
		name   string
		remove func(ctx context.Context, org store.OrgScope, userID string) error
	}{
		{name: "DB-025 removing one member", remove: q.RemoveOrgMember},
		{name: "DB-025 syncing the member list", remove: func(ctx context.Context, org store.OrgScope, _ string) error {
			_, err := q.SyncOrgMembers(ctx, org, nil)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orgID, userID := "org-"+newID(), "user-"+newID()
			mine, sibling := newID(), newID()
			for _, id := range []string{mine, sibling} {
				require.NoError(t, owner.CreateProject(ctx, &domain.Project{ID: id, OrgID: orgID, Name: "p-" + id}))
			}
			org := scopedOrg(ctx, owner, orgID)
			require.NoError(t, owner.AddOrgMember(ctx, org, userID, domain.OrgRoleMember))
			for _, id := range []string{mine, sibling} {
				require.NoError(t, owner.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
					ProjectID: id, ResourceType: "job", ResourceID: newID(), UserID: userID, Actions: []string{domain.ScopeJobsRead},
				}))
				require.NoError(t, owner.CreateTagPolicy(ctx, &domain.TagPolicy{
					ProjectID: id, ResourceType: "job", UserID: userID, TagKey: "team", TagValue: "x", Actions: []string{domain.ScopeJobsRead},
				}))
			}

			require.NoError(t, q.WithTx(store.ProjectScopedContext(ctx, mine), func(txCtx context.Context, _ store.DBTX) error {
				return tc.remove(txCtx, org, userID)
			}))

			var left int
			require.NoError(t, testDB.Pool.QueryRow(ctx, `
				SELECT (SELECT count(*) FROM resource_policies WHERE user_id = $1)
				     + (SELECT count(*) FROM tag_policies WHERE user_id = $1)`, userID).Scan(&left))
			assert.Zero(t, left, "grants that outlived the member")
		})
	}
}
