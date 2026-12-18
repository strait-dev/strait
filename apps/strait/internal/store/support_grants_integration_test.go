//go:build integration

package store_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

func newSupportGrant(t *testing.T, q *store.Queries, scope store.ProjectScope) *domain.SupportGrant {
	t.Helper()
	grant := &domain.SupportGrant{Name: "g", KeyHash: newID(), KeyPrefix: "strait_support_abcde", CreatedBy: "admin"}
	require.NoError(t, q.CreateSupportGrant(context.Background(), scope, grant, time.Hour))
	return grant
}

func TestSupportGrantStore(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)
	project := func(t *testing.T) store.ProjectScope {
		t.Helper()
		id := newID()
		require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: id, OrgID: newID(), Name: "support"}))
		scope, err := store.NewProjectScope(id)
		require.NoError(t, err)
		return scope
	}
	count := func(t *testing.T, scope store.ProjectScope) (n int) {
		t.Helper()
		require.NoError(t, testDB.Pool.QueryRow(ctx, `SELECT count(*) FROM support_grants WHERE project_id = $1`, scope.ProjectID()).Scan(&n))
		return n
	}

	t.Run("DBG-036 a project has at most 20 open grants, also when they are made at once", func(t *testing.T) {
		scope, others := project(t), project(t)
		errs := make([]error, 30)
		group := tasks.Limit(t, 8)
		for i := range errs {
			group.Go(func() {
				grant := &domain.SupportGrant{Name: "g", KeyHash: newID(), KeyPrefix: "p", CreatedBy: "admin"}
				errs[i] = q.CreateSupportGrant(ctx, scope, grant, time.Hour)
			})
		}
		group.Wait()
		refused := 0
		for _, err := range errs {
			if err != nil {
				require.ErrorIs(t, err, store.ErrSupportGrantLimit)
				refused++
			}
		}
		assert.Equal(t, len(errs)-domain.MaxOpenSupportGrants, refused)
		assert.Equal(t, domain.MaxOpenSupportGrants, count(t, scope))
		newSupportGrant(t, q, others)

		listed, err := q.ListSupportGrants(ctx, scope, 2, nil)
		require.NoError(t, err)
		require.Len(t, listed, 2)
		require.NoError(t, q.RevokeSupportGrant(ctx, scope, listed[0].ID))
		newSupportGrant(t, q, scope)
		next, err := q.ListSupportGrants(ctx, scope, 50, &domain.PageCursor{CreatedAt: listed[1].CreatedAt, ID: listed[1].ID})
		require.NoError(t, err)
		assert.Len(t, next, 18, "the page after the two newest of the first 20")
	})

	t.Run("DBG-036 a grant is open by the clock of the database", func(t *testing.T) {
		scope := project(t)
		grant := newSupportGrant(t, q, scope)
		found, err := q.GetOpenSupportGrantByHash(ctx, grant.KeyHash)
		require.NoError(t, err)
		assert.Equal(t, grant.ID, found.ID)
		assert.Equal(t, time.Hour, grant.ExpiresAt.Sub(grant.CreatedAt))

		read := domain.AuditEvent{ActorID: "a", ActorType: "support_grant", Action: domain.AuditActionSupportBundleRead, ResourceType: "run", ResourceID: newID()}
		require.NoError(t, q.RecordSupportRead(ctx, scope, grant.ID, read))
		_, err = testDB.Pool.Exec(ctx, `UPDATE support_grants SET created_at = now() - interval '2 hours', expires_at = clock_timestamp() WHERE id = $1`, grant.ID)
		require.NoError(t, err)
		_, err = q.GetOpenSupportGrantByHash(ctx, grant.KeyHash)
		require.ErrorIs(t, err, store.ErrSupportGrantNotFound)
		require.ErrorIs(t, q.RecordSupportRead(ctx, scope, grant.ID, read), store.ErrSupportGrantNotFound)
	})

	t.Run("DBG-036 a grant longer than 72 hours is refused by the table", func(t *testing.T) {
		scope := project(t)
		grant := &domain.SupportGrant{Name: "g", KeyHash: newID(), KeyPrefix: "p", CreatedBy: "admin"}
		require.Error(t, q.CreateSupportGrant(ctx, scope, grant, domain.MaxSupportGrantHours*time.Hour+time.Second))
		assert.Empty(t, grant.ID)
		require.NoError(t, q.CreateSupportGrant(ctx, scope, grant, domain.MaxSupportGrantHours*time.Hour))
	})

	t.Run("a grant is deleted 30 days after it ended, with the next one made", func(t *testing.T) {
		scope := project(t)
		expired, revoked, recent := newSupportGrant(t, q, scope), newSupportGrant(t, q, scope), newSupportGrant(t, q, scope)
		for id, ended := range map[string]string{expired.ID: "31 days", recent.ID: "29 days"} {
			_, err := testDB.Pool.Exec(ctx, `UPDATE support_grants SET created_at = now() - $2::interval - interval '1 hour', expires_at = now() - $2::interval WHERE id = $1`, id, ended)
			require.NoError(t, err)
		}
		_, err := testDB.Pool.Exec(ctx, `UPDATE support_grants SET revoked_at = now() - interval '31 days' WHERE id = $1`, revoked.ID)
		require.NoError(t, err)
		newSupportGrant(t, q, scope)
		assert.Equal(t, 2, count(t, scope), "the recent one and the new one")
	})
}
