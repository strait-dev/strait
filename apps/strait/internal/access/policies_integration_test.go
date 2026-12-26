//go:build integration

package access_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/testutil"
)

// Granting again what a member already holds replaces the stored policy. The id it answers must be
// the id of that policy, or the caller cannot delete what was granted.
func TestRepeatedPolicyKeepsAnIDThatDeletes_ACC116(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, _ := f.project(t, "org-policy-id")
	resourceID := testutil.ID("job")

	t.Run("ACC-116 a resource policy", func(t *testing.T) {
		grant := func(actions ...string) string {
			p := &domain.ResourcePolicy{
				ProjectID: project.ID, ResourceType: "job", ResourceID: resourceID, UserID: "alice", Actions: actions,
			}
			require.NoError(t, f.q.CreateResourcePolicy(ctx, p))
			return p.ID
		}
		first := grant(domain.PermissionJobsRead)
		again := grant(domain.PermissionJobsRead, domain.PermissionJobsWrite)
		assert.Equal(t, first, again, "one policy, one id")

		_, user, err := f.q.DeleteResourcePolicy(ctx, project.ID, again)
		require.NoError(t, err)
		assert.Equal(t, "alice", user)
		assert.Zero(t, f.count(t, `SELECT count(*) FROM resource_policies WHERE project_id = $1`, project.ID))
	})

	t.Run("ACC-117 a tag policy", func(t *testing.T) {
		grant := func(actions ...string) string {
			p := &domain.TagPolicy{
				ProjectID: project.ID, ResourceType: "job", TagKey: "team", TagValue: "billing", UserID: "alice", Actions: actions,
			}
			require.NoError(t, f.q.CreateTagPolicy(ctx, p))
			return p.ID
		}
		first := grant(domain.PermissionJobsRead)
		again := grant(domain.PermissionJobsRead, domain.PermissionJobsWrite)
		assert.Equal(t, first, again, "one policy, one id")

		_, user, err := f.q.DeleteTagPolicy(ctx, project.ID, again)
		require.NoError(t, err)
		assert.Equal(t, "alice", user)
		assert.Zero(t, f.count(t, `SELECT count(*) FROM tag_policies WHERE project_id = $1`, project.ID))
	})
}

// A tag policy without a value is one policy, like one with a value: granting it again replaces its
// actions, so fewer actions take the others away.
func TestRepeatedTagPolicyWithoutAValueReplacesItsActions_ACC117(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-policy-null")
	grant := func(user, key, value string, actions ...string) {
		require.NoError(t, f.q.CreateTagPolicy(ctx, &domain.TagPolicy{
			ProjectID: project.ID, ResourceType: "job", TagKey: key, TagValue: value, UserID: user, Actions: actions,
		}))
	}
	held := func(user, key, value string) []string {
		actions, err := f.q.GetTagPolicyActionsScoped(ctx, scope, "job", user, map[string]string{key: value})
		require.NoError(t, err)
		return actions
	}
	// These policies are others than the repeated ones, and they stay as they are.
	grant("bob", "tier", "", domain.PermissionJobsRead, domain.PermissionJobsWrite)
	grant("alice", "region", "", domain.PermissionJobsTrigger)

	for key, value := range map[string]string{"team": "billing", "tier": ""} {
		grant("alice", key, value, domain.PermissionJobsRead, domain.PermissionJobsWrite)
		grant("alice", key, value, domain.PermissionJobsRead)
		assert.Equal(t, []string{domain.PermissionJobsRead}, held("alice", key, value),
			"the second policy with tag value %q replaces the first", value)
	}

	assert.ElementsMatch(t, []string{domain.PermissionJobsRead, domain.PermissionJobsWrite}, held("bob", "tier", "any"))
	assert.Equal(t, []string{domain.PermissionJobsTrigger}, held("alice", "region", "any"))
}
