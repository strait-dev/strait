//go:build integration

package projects_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/projects"
	"strait/internal/store"
	"strait/internal/testutil/tasks"
)

// memberWorld is one organization whose members are read at minutes of the clock of the sign-in service.
type memberWorld struct {
	serviceFixture

	org     string
	project *domain.Project
	start   time.Time
}

func newMemberWorld(t *testing.T, f serviceFixture) memberWorld {
	t.Helper()
	org := "org-" + domain.NewIDString()
	project, _ := f.createProject(t, org, "Members")
	return memberWorld{serviceFixture: f, org: org, project: project, start: time.Now().Add(-time.Hour)}
}

func (w memberWorld) at(minute int) time.Time {
	return w.start.Add(time.Duration(minute) * time.Minute)
}

func (w memberWorld) scope(t *testing.T) store.OrgScope {
	t.Helper()
	scope, err := w.q.ResolveOrgScope(t.Context(), w.org)
	require.NoError(t, err)
	return scope
}

func (w memberWorld) add(t *testing.T, minute int, user string, role domain.OrgRole) error {
	t.Helper()
	return w.svc.AddMember(t.Context(), w.scope(t), user, role, w.at(minute))
}

func (w memberWorld) remove(t *testing.T, minute int, user string) error {
	t.Helper()
	return w.svc.RemoveMember(t.Context(), w.scope(t), user, w.at(minute))
}

// sync sends a list of owners.
func (w memberWorld) sync(t *testing.T, minute int, users ...string) error {
	t.Helper()
	members := make([]domain.OrgMember, len(users))
	for i, user := range users {
		members[i] = domain.OrgMember{UserID: user, Role: domain.OrgRoleOwner}
	}
	_, err := w.svc.SyncMembers(t.Context(), w.scope(t), members, w.at(minute))
	return err
}

func (w memberWorld) assign(ctx context.Context, t *testing.T, user string) error {
	t.Helper()
	return w.svc.AssignRole(ctx, &domain.ProjectMemberRole{
		ProjectID: w.project.ID, UserID: user, RoleID: w.adminRoleID(t, w.project.ID),
	})
}

// state is every row that a change of the members writes, with the rows' own versions: a refused change leaves it alone.
func (w memberWorld) state(t *testing.T) []string {
	t.Helper()
	rows, err := w.db.Pool.Query(t.Context(), `
		SELECT concat_ws(' ', 'member', m.user_id, m.role, m.xmin) FROM org_members m WHERE m.org_id = org_id_of($1)
		UNION ALL
		SELECT concat_ws(' ', 'former', f.user_id, f.xmin) FROM org_former_members f WHERE f.org_id = org_id_of($1)
		UNION ALL
		SELECT concat_ws(' ', 'role', r.user_id, r.xmin) FROM project_member_roles r WHERE r.project_id = $2
		UNION ALL
		SELECT concat_ws(' ', 'read', o.members_read_at, o.members_list_read_at) FROM organizations o WHERE o.id = org_id_of($1)
		ORDER BY 1`, w.org, w.project.ID)
	require.NoError(t, err)
	state, err := pgx.CollectRows(rows, pgx.RowTo[string])
	require.NoError(t, err)
	return state
}

func (w memberWorld) role(t *testing.T, user string) domain.OrgRole {
	t.Helper()
	role, err := w.q.GetOrgRole(t.Context(), w.scope(t), user)
	require.NoError(t, err)
	return role
}

// The sign-in service sends the members of an organization over the network, so a call can arrive late or twice. What
// was read before something that was applied changes nothing.
func TestMemberReads(t *testing.T) {
	f := newServiceFixture(t)

	refused := func(t *testing.T, w memberWorld, call func() error) {
		t.Helper()
		before := w.state(t)
		require.ErrorIs(t, call(), projects.ErrMembersOutdated)
		assert.Equal(t, before, w.state(t), "a refused change writes nothing")
	}

	t.Run("PROJ-131 a list read before a removal does not bring the person back", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 1, "boss", "target"))
		require.NoError(t, w.assign(t.Context(), t, "target"))
		require.NoError(t, w.remove(t, 3, "target"))

		refused(t, w, func() error { return w.sync(t, 1, "boss", "target") })
		refused(t, w, func() error { return w.sync(t, 2, "boss", "target") })
		refused(t, w, func() error { return w.sync(t, 3, "boss", "target") })
		refused(t, w, func() error { return w.add(t, 2, "target", domain.OrgRoleOwner) })
		refused(t, w, func() error { return w.add(t, 3, "target", domain.OrgRoleOwner) })
		require.ErrorIs(t, w.assign(t.Context(), t, "target"), projects.ErrNotOrgMember)

		require.NoError(t, w.sync(t, 4, "boss", "target"), "a list read after the removal has them again")
		assert.Equal(t, domain.OrgRoleOwner, w.role(t, "target"))
	})

	t.Run("PROJ-132 the same call again changes nothing and succeeds", func(t *testing.T) {
		w := newMemberWorld(t, f)
		again := func(call func() error) {
			t.Helper()
			require.NoError(t, call())
			before := w.state(t)
			require.NoError(t, call())
			assert.Equal(t, before, w.state(t))
		}
		again(func() error { return w.sync(t, 1, "boss", "leaver") })
		again(func() error { return w.sync(t, 2, "boss") })
		require.NoError(t, w.add(t, 3, "other", domain.OrgRoleMember))
		require.NoError(t, w.add(t, 3, "other", domain.OrgRoleMember))
		assert.Equal(t, domain.OrgRoleMember, w.role(t, "other"))
		again(func() error { return w.remove(t, 4, "other") })
	})

	t.Run("PROJ-133 an older list does not undo a newer change of one member", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 1, "boss", "target"))
		require.NoError(t, w.add(t, 3, "target", domain.OrgRoleMember))

		refused(t, w, func() error { return w.sync(t, 2, "boss", "target") })
		refused(t, w, func() error { return w.add(t, 2, "target", domain.OrgRoleOwner) })
		assert.Equal(t, domain.OrgRoleMember, w.role(t, "target"), "the old role does not come back")
	})

	t.Run("PROJ-133 a list is newer than what was read of one member before it", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 2, "boss", "kept"))

		refused(t, w, func() error { return w.add(t, 1, "left-out", domain.OrgRoleOwner) })
		refused(t, w, func() error { return w.remove(t, 1, "kept") })
		require.NoError(t, w.remove(t, 1, "left-out"), "they are no member, as the caller wants")
	})

	t.Run("PROJ-133 changes of two people may arrive in either order", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 1, "boss", "leaver"))
		require.NoError(t, w.add(t, 4, "late", domain.OrgRoleMember))
		require.NoError(t, w.add(t, 3, "early", domain.OrgRoleMember))
		require.NoError(t, w.remove(t, 2, "leaver"))

		assert.Equal(t, domain.OrgRoleMember, w.role(t, "early"))
		assert.Empty(t, w.role(t, "leaver"))
		refused(t, w, func() error { return w.sync(t, 3, "boss") })
	})

	t.Run("PROJ-134 a read time that is missing or too far ahead is refused", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 1, "boss"))
		before := w.state(t)
		scope := w.scope(t)
		boss := []domain.OrgMember{{UserID: "boss", Role: domain.OrgRoleOwner}}
		for name, readAt := range map[string]time.Time{"missing": {}, "ahead": time.Now().Add(6 * time.Minute)} {
			_, err := w.svc.SyncMembers(t.Context(), scope, boss, readAt)
			require.ErrorIs(t, err, projects.ErrMembersReadAt, name)
			require.ErrorIs(t, w.svc.AddMember(t.Context(), scope, "new", domain.OrgRoleMember, readAt), projects.ErrMembersReadAt, name)
			require.ErrorIs(t, w.svc.RemoveMember(t.Context(), scope, "boss", readAt), projects.ErrMembersReadAt, name)
		}
		assert.Equal(t, before, w.state(t))

		_, err := w.svc.SyncMembers(t.Context(), scope, boss, time.Now().Add(4*time.Minute))
		require.NoError(t, err, "the clocks of two servers differ a little")
	})

	t.Run("PROJ-131 a removal of before read times were kept gives way to a list", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 1, "boss", "target"))
		require.NoError(t, w.remove(t, 2, "target"))
		_, err := w.db.Pool.Exec(t.Context(), `UPDATE organizations SET members_read_at = NULL, members_list_read_at = NULL WHERE id = org_id_of($1)`, w.org)
		require.NoError(t, err)
		_, err = w.db.Pool.Exec(t.Context(), `UPDATE org_former_members SET read_at = NULL WHERE org_id = org_id_of($1)`, w.org)
		require.NoError(t, err)

		require.NoError(t, w.sync(t, 1, "boss", "target"))
		assert.Equal(t, domain.OrgRoleOwner, w.role(t, "target"))
	})
}

// A role given while the person is removed must not outlive the removal.
func TestMemberReads_PROJ135_ARoleAndARemovalAtTheSameMoment(t *testing.T) {
	f := newServiceFixture(t)

	t.Run("the removal waits for the role and takes it away", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 1, "boss", "target"))
		scope := w.scope(t)
		removal := tasks.New(t)
		removed := make(chan error, 1)
		require.NoError(t, w.q.WithTxQueries(t.Context(), func(tx *store.Queries) error {
			if err := tx.AssignMemberRole(t.Context(), &domain.ProjectMemberRole{
				ProjectID: w.project.ID, UserID: "target", RoleID: w.adminRoleID(t, w.project.ID),
			}); err != nil {
				return err
			}
			removal.Go(func() { removed <- w.svc.RemoveMember(t.Context(), scope, "target", w.at(2)) })
			w.waitsForLock(t)
			return nil
		}))
		removal.Wait()
		require.NoError(t, <-removed)
		assert.Zero(t, w.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1 AND user_id = 'target'`, w.project.ID))
	})

	t.Run("the role waits for the removal and is refused", func(t *testing.T) {
		w := newMemberWorld(t, f)
		require.NoError(t, w.sync(t, 1, "boss", "target"))
		scope := w.scope(t)
		roleID := w.adminRoleID(t, w.project.ID)
		grant := tasks.New(t)
		granted := make(chan error, 1)
		require.NoError(t, w.q.WithTxQueries(t.Context(), func(tx *store.Queries) error {
			if err := tx.RemoveOrgMember(t.Context(), scope, "target", w.at(2)); err != nil {
				return err
			}
			grant.Go(func() {
				granted <- w.svc.AssignRole(t.Context(), &domain.ProjectMemberRole{ProjectID: w.project.ID, UserID: "target", RoleID: roleID})
			})
			w.waitsForLock(t)
			return nil
		}))
		grant.Wait()
		require.ErrorIs(t, <-granted, projects.ErrNotOrgMember)
		assert.Zero(t, w.count(t, `SELECT COUNT(*) FROM project_member_roles WHERE project_id = $1 AND user_id = 'target'`, w.project.ID))
	})

	t.Run("calls that race end as the newest one says", func(t *testing.T) {
		for range 20 {
			w := newMemberWorld(t, f)
			scope := w.scope(t)
			list := []domain.OrgMember{{UserID: "boss", Role: domain.OrgRoleOwner}, {UserID: "target", Role: domain.OrgRoleOwner}}
			results := make(chan error, 3)
			calls := tasks.New(t)
			calls.Go(func() {
				_, err := w.svc.SyncMembers(t.Context(), scope, list, w.at(1))
				results <- err
			})
			calls.Go(func() {
				_, err := w.svc.SyncMembers(t.Context(), scope, list, w.at(2))
				results <- err
			})
			calls.Go(func() { results <- w.svc.RemoveMember(t.Context(), scope, "target", w.at(3)) })
			calls.Wait()
			close(results)
			for err := range results {
				if err != nil && !errors.Is(err, projects.ErrMembersOutdated) {
					require.NoError(t, err)
				}
			}
			assert.Empty(t, w.role(t, "target"))
		}
	})
}

// waitsForLock returns once a call waits for the members of an organization.
func (w memberWorld) waitsForLock(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		return w.count(t, `
			SELECT COUNT(*) FROM pg_locks
			WHERE NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database())`) > 0
	}, 10*time.Second, 10*time.Millisecond)
}
