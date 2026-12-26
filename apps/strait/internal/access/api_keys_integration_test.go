//go:build integration

package access_test

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/crypto"
	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"
)

func (f accessFixture) apiKey(t *testing.T, projectID string) *domain.APIKey {
	t.Helper()
	key := &domain.APIKey{
		ProjectID: projectID, Name: "key " + testutil.ID(t.Name()),
		KeyHash: crypto.HashAPIKey(uuid.NewString()), KeyPrefix: "strait_abcde",
		Scopes: []string{domain.PermissionJobsRead},
	}
	require.NoError(t, f.q.CreateAPIKey(t.Context(), key))
	return key
}

// topics are the domain events of one kind of aggregate, oldest first.
func (f accessFixture) topics(t *testing.T, projectID, aggregate string) []string {
	t.Helper()
	rows, err := f.db.Pool.Query(t.Context(), `
		SELECT topic FROM event_outbox
		WHERE project_id = $1 AND aggregate_type = $2 AND topic NOT LIKE 'cache.%'
		ORDER BY seq`, projectID, aggregate)
	require.NoError(t, err)
	defer rows.Close()
	var topics []string
	for rows.Next() {
		var topic string
		require.NoError(t, rows.Scan(&topic))
		topics = append(topics, topic)
	}
	require.NoError(t, rows.Err())
	return topics
}

func TestDeadKeyPurge(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, _ := f.project(t, "org-purge")
	day := 24 * time.Hour

	age := func(column string, days int) string {
		key := f.apiKey(t, project.ID)
		// column is one of the three fixed names below, never input.
		_, err := f.db.Pool.Exec(ctx, `UPDATE api_keys SET `+column+` = $2 WHERE id = $1`, key.ID, time.Now().Add(-time.Duration(days)*day))
		require.NoError(t, err)
		return key.ID
	}
	kept := make([]string, 0, 4)
	purged := make([]string, 0, 3)
	for _, column := range []string{"revoked_at", "expires_at", "grace_expires_at"} {
		kept = append(kept, age(column, 89))
		purged = append(purged, age(column, 91))
	}
	live := f.apiKey(t, project.ID)
	kept = append(kept, live.ID)

	n, err := f.q.PurgeDeadAPIKeys(ctx, time.Now().Add(-domain.APIKeyRetention), 100)
	require.NoError(t, err)

	t.Run("ACC-037 a key dead for 89 days is kept and one dead for 91 is purged", func(t *testing.T) {
		assert.Equal(t, int64(len(purged)), n)
		for _, id := range kept {
			assert.Equal(t, 1, f.count(t, `SELECT COUNT(*) FROM api_keys WHERE id = $1`, id))
		}
		for _, id := range purged {
			assert.Zero(t, f.count(t, `SELECT COUNT(*) FROM api_keys WHERE id = $1`, id))
		}
	})
}

func TestAccessEvents(t *testing.T) {
	f := newAccessFixture(t)
	ctx := t.Context()
	project, scope := f.project(t, "org-events")

	t.Run("ACC-150 creating, rotating, and revoking a key each publish one event", func(t *testing.T) {
		old := f.apiKey(t, project.ID)
		next := &domain.APIKey{
			ProjectID: project.ID, Name: "rotated", KeyHash: crypto.HashAPIKey(uuid.NewString()),
			KeyPrefix: "strait_fghij", Scopes: old.Scopes,
		}
		require.NoError(t, f.q.CreateRotatedAPIKey(ctx, old.ID, next, time.Now().Add(time.Hour)))
		require.NoError(t, f.q.RevokeAPIKey(ctx, scope, next.ID))
		require.NoError(t, f.q.TouchAPIKeyLastUsed(ctx, old.ID))

		assert.Equal(t, []string{"api_key.created", "api_key.created", "api_key.rotated", "api_key.revoked"},
			f.topics(t, project.ID, "api_key"))
		assert.Zero(t, f.count(t, `SELECT COUNT(*) FROM event_outbox WHERE project_id = $1 AND topic LIKE 'api\_key.%' AND payload::text LIKE '%key_hash%'`, project.ID))
	})

	t.Run("ACC-150 role changes publish events", func(t *testing.T) {
		f.member(t, "org-events", "user-events")
		before := len(f.topics(t, project.ID, "role"))
		role := &domain.ProjectRole{ProjectID: project.ID, Name: "events", Permissions: []string{domain.PermissionJobsRead}}
		require.NoError(t, f.q.CreateProjectRole(ctx, role))
		require.NoError(t, f.q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: project.ID, UserID: "user-events", RoleID: role.ID}))
		role.Permissions = []string{domain.PermissionJobsWrite}
		require.NoError(t, f.q.UpdateProjectRole(ctx, scope, role))
		require.NoError(t, f.q.RemoveMemberRole(ctx, project.ID, "user-events"))
		require.NoError(t, f.q.DeleteProjectRole(ctx, scope, role.ID))

		assert.Equal(t, []string{"role.created", "role.updated", "role.deleted"}, f.topics(t, project.ID, "role")[before:])
		assert.Equal(t, []string{"member.added", "member.removed"}, f.topics(t, project.ID, "member"))
	})

	t.Run("ACC-150 a change that rolls back publishes nothing", func(t *testing.T) {
		before := f.count(t, `SELECT COUNT(*) FROM event_outbox WHERE project_id = $1`, project.ID)
		tx, err := f.db.Pool.Begin(ctx)
		require.NoError(t, err)
		require.NoError(t, store.New(tx).CreateProjectRole(ctx, &domain.ProjectRole{
			ProjectID: project.ID, Name: "abandoned", Permissions: []string{domain.PermissionJobsRead},
		}))
		require.NoError(t, tx.Rollback(ctx))

		assert.Equal(t, before, f.count(t, `SELECT COUNT(*) FROM event_outbox WHERE project_id = $1`, project.ID))
	})
}
