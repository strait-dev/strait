package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

func projectRoleScanFn(now time.Time, withParent, isSystem bool) func(dest ...any) error {
	return func(dest ...any) error {
		description := "role description"
		*mustBe[*string](dest[0]) = "role-1"
		*mustBe[*string](dest[1]) = "project-1"
		*mustBe[*string](dest[2]) = "operator"
		*mustBe[**string](dest[3]) = &description
		*mustBe[*[]string](dest[4]) = []string{"jobs:read", "runs:read"}
		if withParent {
			parent := "parent-role"
			*mustBe[**string](dest[5]) = &parent
		}
		*mustBe[*bool](dest[6]) = isSystem
		*mustBe[*time.Time](dest[7]) = now
		*mustBe[*time.Time](dest[8]) = now.Add(time.Second)
		return nil
	}
}

// noProjectAdminRow answers the admin check for a project with no admin.
func noProjectAdminRow(context.Context, string, ...any) pgx.Row {
	return &mockRow{scanFn: func(dest ...any) error {
		*mustBe[*bool](dest[0]) = false
		return nil
	}}
}

func TestRBACProjectRolesUnit(t *testing.T) {
	t.Parallel()

	t.Run("creates project role with defaults and parent validation", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		var queryRows int
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				queryRows++
				switch {
				case strings.Contains(sql, "SELECT EXISTS"):
					require.Equal(t, []any{"parent-role", "project-1"}, args)
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*bool](dest[0]) = true
						return nil
					}}
				case strings.Contains(sql, "INSERT INTO project_roles"):
					require.NotEmpty(t, args[0])
					require.Equal(t, "project-1", args[1])
					require.Equal(t, "parent-role", args[5])
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*time.Time](dest[0]) = now
						*mustBe[*time.Time](dest[1]) = now
						return nil
					}}
				default:
					require.Failf(t, "unexpected query", "sql=%s args=%v", sql, args)
					return &mockRow{}
				}
			},
		}
		role := &domain.ProjectRole{ProjectID: "project-1", Name: "operator", Permissions: []string{"jobs:read"}, ParentRoleID: "parent-role"}

		require.NoError(t, New(db).CreateProjectRole(context.Background(), role))
		require.NotEmpty(t, role.ID)
		require.Equal(t, 2, queryRows)

		err := New(&mockDBTX{}).CreateProjectRole(context.Background(), &domain.ProjectRole{ID: "role-1", ParentRoleID: "role-1"})
		require.ErrorContains(t, err, "parent role cannot reference itself")

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*bool](dest[0]) = false
				return nil
			}}
		}
		err = New(db).CreateProjectRole(context.Background(), &domain.ProjectRole{ProjectID: "project-1", ParentRoleID: "foreign-role"})
		require.ErrorIs(t, err, ErrRoleNotFound)

		createErr := errors.New("insert failed")
		db.queryRowFn = func(_ context.Context, sql string, _ ...any) pgx.Row {
			if strings.Contains(sql, "SELECT EXISTS") {
				return &mockRow{scanFn: func(dest ...any) error {
					*mustBe[*bool](dest[0]) = true
					return nil
				}}
			}
			return &mockRow{scanFn: func(...any) error { return createErr }}
		}
		err = New(db).CreateProjectRole(context.Background(), &domain.ProjectRole{ProjectID: "project-1", ParentRoleID: "parent-role"})
		require.ErrorContains(t, err, "create project role")
		require.ErrorIs(t, err, createErr)
	})

	t.Run("gets lists updates and deletes roles", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "SELECT id, project_id"):
					require.Equal(t, []any{"role-1", unitScopeProjectID}, args)
					return &mockRow{scanFn: projectRoleScanFn(now, false, false)}
				case strings.Contains(sql, "UPDATE project_roles"):
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*time.Time](dest[0]) = now.Add(2 * time.Second)
						return nil
					}}
				default:
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*bool](dest[0]) = false
						return nil
					}}
				}
			},
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "created_at < $2")
				require.Equal(t, []any{unitScopeProjectID, now, 10}, args)
				return &mockRows{scanFns: []func(dest ...any) error{projectRoleScanFn(now, true, false)}}, nil
			},
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				if strings.Contains(sql, "pg_advisory_xact_lock") {
					return pgconn.NewCommandTag("SELECT 1"), nil
				}
				require.Contains(t, sql, "DELETE FROM project_roles")
				require.Equal(t, []any{"role-1", unitScopeProjectID}, args)
				return pgconn.NewCommandTag("DELETE 1"), nil
			},
		}

		role, err := New(db).GetProjectRole(context.Background(), scopedProject(unitScopeProjectID), "role-1")
		require.NoError(t, err)
		require.Equal(t, "role description", role.Description)

		roles, err := New(db).ListProjectRolesScoped(context.Background(), scopedProject(unitScopeProjectID), 10, &domain.PageCursor{CreatedAt: now})
		require.NoError(t, err)
		require.Len(t, roles, 1)
		require.Equal(t, "parent-role", roles[0].ParentRoleID)

		require.NoError(t, New(db).UpdateProjectRole(context.Background(), scopedProject(unitScopeProjectID), &domain.ProjectRole{ID: "role-1", Name: "updated"}))
		require.NoError(t, New(db).DeleteProjectRole(context.Background(), scopedProject(unitScopeProjectID), "role-1"))

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}
		_, err = New(db).GetProjectRole(context.Background(), scopedProject(unitScopeProjectID), "missing")
		require.ErrorIs(t, err, ErrRoleNotFound)
		require.ErrorIs(t, New(db).UpdateProjectRole(context.Background(), scopedProject(unitScopeProjectID), &domain.ProjectRole{ID: "missing"}), ErrRoleNotFound)

		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("DELETE 0"), nil
		}
		db.queryRowFn = noProjectAdminRow
		require.ErrorIs(t, New(db).DeleteProjectRole(context.Background(), scopedProject(unitScopeProjectID), "missing"), ErrRoleNotFound)
	})

	t.Run("update blocks system roles self parents and cycles", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		tests := []struct {
			name       string
			role       *domain.ProjectRole
			existing   func(dest ...any) error
			cycle      bool
			wantString string
			wantIs     error
		}{
			{name: "system", role: &domain.ProjectRole{ID: "role-1"}, existing: projectRoleScanFn(now, false, true), wantIs: ErrRoleNotFound},
			{name: "self parent", role: &domain.ProjectRole{ID: "role-1", ParentRoleID: "role-1"}, existing: projectRoleScanFn(now, false, false), wantString: "parent role cannot reference itself"},
			{name: "cycle", role: &domain.ProjectRole{ID: "role-1", ParentRoleID: "parent-role"}, existing: projectRoleScanFn(now, false, false), cycle: true, wantString: "parent role would create a cycle"},
		}
		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				var rowCalls int
				db := &mockDBTX{
					queryRowFn: func(_ context.Context, sql string, _ ...any) pgx.Row {
						rowCalls++
						switch {
						case rowCalls == 1:
							return &mockRow{scanFn: tc.existing}
						case strings.Contains(sql, "SELECT EXISTS") && strings.Contains(sql, "WHERE id = $1 AND project_id"):
							return &mockRow{scanFn: func(dest ...any) error {
								*mustBe[*bool](dest[0]) = true
								return nil
							}}
						default:
							return &mockRow{scanFn: func(dest ...any) error {
								*mustBe[*bool](dest[0]) = tc.cycle
								return nil
							}}
						}
					},
				}

				err := New(db).UpdateProjectRole(context.Background(), scopedProject(unitScopeProjectID), tc.role)
				if tc.wantIs != nil {
					require.ErrorIs(t, err, tc.wantIs)
				} else {
					require.ErrorContains(t, err, tc.wantString)
				}
			})
		}
	})
}

func TestRBACMembersAndPermissionsUnit(t *testing.T) {
	t.Parallel()

	t.Run("assign get remove and list member roles", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		grantedBy := "admin"
		var deletes []string
		db := &mockDBTX{
			queryRowFn: func(ctx context.Context, sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "AS has_admin"):
					return noProjectAdminRow(ctx, sql)
				case strings.Contains(sql, "FROM org_members"):
					// The user is not an outsider of the project's organization.
					return &mockRow{scanFn: func(...any) error { return nil }}
				case strings.Contains(sql, "INSERT INTO project_member_roles"):
					require.NotEmpty(t, args[0])
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = mustBe[string](args[0])
						*mustBe[*time.Time](dest[1]) = now
						return nil
					}}
				default:
					require.Equal(t, []any{unitScopeProjectID, "user-1"}, args)
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = "member-1"
						*mustBe[*string](dest[1]) = "project-1"
						*mustBe[*string](dest[2]) = "user-1"
						*mustBe[*string](dest[3]) = "role-1"
						*mustBe[**string](dest[4]) = &grantedBy
						*mustBe[*time.Time](dest[5]) = now
						return nil
					}}
				}
			},
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "created_at < $2")
				require.Equal(t, []any{unitScopeProjectID, now, 5}, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*string](dest[0]) = "member-1"
						*mustBe[*string](dest[1]) = "project-1"
						*mustBe[*string](dest[2]) = "user-1"
						*mustBe[*string](dest[3]) = "role-1"
						*mustBe[**string](dest[4]) = &grantedBy
						*mustBe[*time.Time](dest[5]) = now
						return nil
					},
				}}, nil
			},
			execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
				if strings.Contains(sql, "pg_advisory_xact_lock") {
					return pgconn.NewCommandTag("SELECT 1"), nil
				}
				deletes = append(deletes, sql)
				require.Equal(t, []any{"project-1", "user-1"}, args)
				return pgconn.NewCommandTag("DELETE 1"), nil
			},
		}

		member := &domain.ProjectMemberRole{ProjectID: "project-1", UserID: "user-1", RoleID: "role-1", GrantedBy: "admin"}
		require.NoError(t, New(db).AssignMemberRole(context.Background(), member))
		require.NotEmpty(t, member.ID)

		got, err := New(db).GetMemberRoleScoped(context.Background(), scopedProject(unitScopeProjectID), "user-1")
		require.NoError(t, err)
		require.Equal(t, "admin", got.GrantedBy)

		members, err := New(db).ListProjectMembersScoped(context.Background(), scopedProject(unitScopeProjectID), 5, &domain.PageCursor{CreatedAt: now})
		require.NoError(t, err)
		require.Len(t, members, 1)

		require.NoError(t, New(db).RemoveMemberRole(context.Background(), "project-1", "user-1"))
		require.Len(t, deletes, 3)
		require.Contains(t, deletes[0], "DELETE FROM project_member_roles")
		require.Contains(t, deletes[1], "DELETE FROM resource_policies")
		require.Contains(t, deletes[2], "DELETE FROM tag_policies")

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}
		got, err = New(db).GetMemberRoleScoped(context.Background(), scopedProject(unitScopeProjectID), "missing")
		require.NoError(t, err)
		require.Nil(t, got)

		db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
			return pgconn.NewCommandTag("DELETE 0"), nil
		}
		db.queryRowFn = noProjectAdminRow
		require.ErrorIs(t, New(db).RemoveMemberRole(context.Background(), "project-1", "missing"), ErrMemberNotFound)
	})

	t.Run("deduplicates permissions and reports version", func(t *testing.T) {
		t.Parallel()

		db := &mockDBTX{
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "WITH RECURSIVE role_tree")
				require.Equal(t, []any{unitScopeProjectID, "user-1"}, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*[]string](dest[0]) = []string{"jobs:read", "jobs:write"}
						*mustBe[*int64](dest[1]) = 7
						return nil
					},
					func(dest ...any) error {
						*mustBe[*[]string](dest[0]) = []string{"jobs:read", "runs:read"}
						*mustBe[*int64](dest[1]) = 9
						return nil
					},
				}}, nil
			},
		}
		perms, version, err := New(db).GetUserPermissionsWithVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "user-1")
		require.NoError(t, err)
		require.Equal(t, []string{"jobs:read", "jobs:write", "runs:read"}, perms)
		require.EqualValues(t, 9, version)

		accessDB := &mockDBTX{queryRowFn: func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(dest ...any) error {
				*mustBe[*bool](dest[0]) = true
				return nil
			}}
		}}
		ok, err := New(accessDB).UserHasProjectAccess(context.Background(), "user-1", "project-1")
		require.NoError(t, err)
		require.True(t, ok)

		db.queryFn = func(context.Context, string, ...any) (pgx.Rows, error) {
			return &mockRows{}, nil
		}
		perms, version, err = New(db).GetUserPermissionsWithVersionScoped(context.Background(), scopedProject(unitScopeProjectID), "missing")
		require.NoError(t, err)
		require.Nil(t, perms)
		require.Zero(t, version)
	})
}

func TestRBACPoliciesUnit(t *testing.T) {
	t.Parallel()

	t.Run("resource policies create get delete and list", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "INSERT INTO resource_policies"):
					require.NotEmpty(t, args[0])
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = "stored-policy"
						*mustBe[*time.Time](dest[1]) = now
						return nil
					}}
				case strings.Contains(sql, "SELECT actions"):
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*[]string](dest[0]) = []string{"read"}
						return nil
					}}
				default:
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = "project-1"
						*mustBe[*string](dest[1]) = "user-1"
						return nil
					}}
				}
			},
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				require.Contains(t, sql, "created_at < $4")
				require.Equal(t, []any{unitScopeProjectID, "job", "job-1", now, 10}, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*string](dest[0]) = "policy-1"
						*mustBe[*string](dest[1]) = "project-1"
						*mustBe[*string](dest[2]) = "job"
						*mustBe[*string](dest[3]) = "job-1"
						*mustBe[*string](dest[4]) = "user-1"
						*mustBe[*[]string](dest[5]) = []string{"read"}
						*mustBe[*time.Time](dest[6]) = now
						return nil
					},
				}}, nil
			},
		}
		policy := &domain.ResourcePolicy{ProjectID: "project-1", ResourceType: "job", ResourceID: "job-1", UserID: "user-1", Actions: []string{"read"}}
		require.NoError(t, New(db).CreateResourcePolicy(context.Background(), policy))
		require.Equal(t, "stored-policy", policy.ID, "a repeated grant answers the id of the stored row")

		actions, err := New(db).GetResourcePoliciesScoped(context.Background(), scopedProject(unitScopeProjectID), "job", "job-1", "user-1")
		require.NoError(t, err)
		require.Equal(t, []string{"read"}, actions)

		deletedProject, userID, err := New(db).DeleteResourcePolicy(context.Background(), "project-1", "policy-1")
		require.NoError(t, err)
		require.Equal(t, "project-1", deletedProject)
		require.Equal(t, "user-1", userID)

		list, err := New(db).ListResourcePoliciesScoped(context.Background(), scopedProject(unitScopeProjectID), "job", "job-1", 10, &domain.PageCursor{CreatedAt: now})
		require.NoError(t, err)
		require.Len(t, list, 1)

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}
		actions, err = New(db).GetResourcePoliciesScoped(context.Background(), scopedProject(unitScopeProjectID), "job", "job-1", "missing")
		require.NoError(t, err)
		require.Nil(t, actions)
		_, _, err = New(db).DeleteResourcePolicy(context.Background(), "project-1", "missing")
		require.ErrorIs(t, err, ErrResourcePolicyNotFound)
	})

	t.Run("tag policies create list delete and match actions", func(t *testing.T) {
		t.Parallel()

		now := time.Now().UTC()
		tagValue := "payments"
		db := &mockDBTX{
			queryRowFn: func(_ context.Context, sql string, args ...any) pgx.Row {
				switch {
				case strings.Contains(sql, "INSERT INTO tag_policies"):
					require.Nil(t, args[5])
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = "stored-policy"
						*mustBe[*time.Time](dest[1]) = now
						return nil
					}}
				default:
					return &mockRow{scanFn: func(dest ...any) error {
						*mustBe[*string](dest[0]) = "project-1"
						*mustBe[*string](dest[1]) = "user-1"
						return nil
					}}
				}
			},
			queryFn: func(_ context.Context, sql string, args ...any) (pgx.Rows, error) {
				if strings.Contains(sql, "SELECT tag_key, tag_value, actions") {
					require.Equal(t, []any{unitScopeProjectID, "job", "user-1"}, args)
					return &mockRows{scanFns: []func(dest ...any) error{
						func(dest ...any) error {
							*mustBe[*string](dest[0]) = "team"
							*mustBe[**string](dest[1]) = &tagValue
							*mustBe[*[]string](dest[2]) = []string{"read", "write"}
							return nil
						},
						func(dest ...any) error {
							*mustBe[*string](dest[0]) = "team"
							*mustBe[**string](dest[1]) = &tagValue
							*mustBe[*[]string](dest[2]) = []string{"read"}
							return nil
						},
						func(dest ...any) error {
							*mustBe[*string](dest[0]) = "region"
							*mustBe[*[]string](dest[2]) = []string{"ignored"}
							return nil
						},
					}}, nil
				}
				require.Contains(t, sql, "resource_type = $2")
				require.Contains(t, sql, "user_id = $3")
				require.Contains(t, sql, "created_at < $4")
				require.Equal(t, []any{unitScopeProjectID, "job", "user-1", now, 10}, args)
				return &mockRows{scanFns: []func(dest ...any) error{
					func(dest ...any) error {
						*mustBe[*string](dest[0]) = "tag-policy-1"
						*mustBe[*string](dest[1]) = "project-1"
						*mustBe[*string](dest[2]) = "job"
						*mustBe[*string](dest[3]) = "user-1"
						*mustBe[*string](dest[4]) = "team"
						*mustBe[**string](dest[5]) = &tagValue
						*mustBe[*[]string](dest[6]) = []string{"read"}
						*mustBe[*time.Time](dest[7]) = now
						return nil
					},
				}}, nil
			},
		}

		policy := &domain.TagPolicy{ProjectID: "project-1", ResourceType: "job", UserID: "user-1", TagKey: "team", Actions: []string{"read"}}
		require.NoError(t, New(db).CreateTagPolicy(context.Background(), policy))
		require.Equal(t, "stored-policy", policy.ID, "a repeated grant answers the id of the stored row")

		list, err := New(db).ListTagPoliciesScoped(context.Background(), scopedProject(unitScopeProjectID), "job", "user-1", 10, &domain.PageCursor{CreatedAt: now})
		require.NoError(t, err)
		require.Len(t, list, 1)
		require.Equal(t, "payments", list[0].TagValue)

		actions, err := New(db).GetTagPolicyActionsScoped(context.Background(), scopedProject(unitScopeProjectID), "job", "user-1", map[string]string{"team": "payments"})
		require.NoError(t, err)
		require.Equal(t, []string{"read", "write"}, actions)

		deletedProject, userID, err := New(db).DeleteTagPolicy(context.Background(), "project-1", "tag-policy-1")
		require.NoError(t, err)
		require.Equal(t, "project-1", deletedProject)
		require.Equal(t, "user-1", userID)

		db.queryRowFn = func(context.Context, string, ...any) pgx.Row {
			return &mockRow{scanFn: func(...any) error { return pgx.ErrNoRows }}
		}
		_, _, err = New(db).DeleteTagPolicy(context.Background(), "project-1", "missing")
		require.ErrorIs(t, err, ErrTagPolicyNotFound)

		db.queryFn = func(context.Context, string, ...any) (pgx.Rows, error) {
			return &mockRows{}, nil
		}
		actions, err = New(db).GetTagPolicyActionsScoped(context.Background(), scopedProject(unitScopeProjectID), "job", "user-1", map[string]string{"team": "other"})
		require.NoError(t, err)
		require.Nil(t, actions)
	})
}

func TestRBACSeedProjectSystemRolesUnit(t *testing.T) {
	t.Parallel()

	var execs int
	db := &mockDBTX{
		execFn: func(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
			require.Contains(t, sql, "ON CONFLICT")
			require.Equal(t, "project-1", args[1])
			require.True(t, mustBe[bool](args[5]))
			execs++
			return pgconn.NewCommandTag("INSERT 0 1"), nil
		},
	}
	require.NoError(t, New(db).SeedProjectSystemRoles(context.Background(), "project-1"))
	require.Equal(t, len(domain.BuiltInRolePermissions), execs)

	seedErr := errors.New("seed failed")
	db.execFn = func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, seedErr
	}
	err := New(db).SeedProjectSystemRoles(context.Background(), "project-1")
	require.ErrorContains(t, err, "seed system role")
	require.ErrorIs(t, err, seedErr)
}
