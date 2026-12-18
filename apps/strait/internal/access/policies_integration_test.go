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
		first := grant(domain.ScopeJobsRead)
		again := grant(domain.ScopeJobsRead, domain.ScopeJobsWrite)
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
		first := grant(domain.ScopeJobsRead)
		again := grant(domain.ScopeJobsRead, domain.ScopeJobsWrite)
		assert.Equal(t, first, again, "one policy, one id")

		_, user, err := f.q.DeleteTagPolicy(ctx, project.ID, again)
		require.NoError(t, err)
		assert.Equal(t, "alice", user)
		assert.Zero(t, f.count(t, `SELECT count(*) FROM tag_policies WHERE project_id = $1`, project.ID))
	})
}
