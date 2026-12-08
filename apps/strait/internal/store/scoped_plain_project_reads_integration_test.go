//go:build integration

package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"strait/internal/domain"
	"strait/internal/store"
	"strait/internal/testutil"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The reads that once took a bare project id hold the project of the caller: another project reads
// none of the rows, a call without a scope is refused, and a soft-deleted project reads none.
func TestScopedEventTriggerReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	owner := scopedProject(newID())
	other := scopedProject(newID())
	projectID := owner.ProjectID()
	require.NoError(t, q.CreateProject(ctx, &domain.Project{ID: projectID, Name: "triggers", OrgID: "org-" + newID()}))

	_, run := mustCreateJobRunWithBuildFactory(t, ctx, q, projectID, domain.RunStateWaiting)
	now := time.Now().UTC()
	prefix := "scoped.prefix." + newID() + "."
	mustCreateJobRunEventTrigger(t, ctx, q, projectID, run.ID, domain.EventTriggerStatusWaiting, prefix+"one", now, nil, nil)

	reads := []struct {
		name  string
		count func(scope store.ProjectScope) (int, error)
	}{
		{"ListEventTriggersByProjectScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListEventTriggersByProjectScoped(ctx, scope, "", "", "", 10, nil)
			return len(rows), err
		}},
		{"ListEventTriggersByKeyPrefixScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListEventTriggersByKeyPrefixScoped(ctx, scope, prefix)
			return len(rows), err
		}},
		{"GetEventTriggerStatsScoped", func(scope store.ProjectScope) (int, error) {
			stats, err := q.GetEventTriggerStatsScoped(ctx, scope)
			if err != nil {
				return 0, err
			}
			return stats.TotalCount, nil
		}},
	}
	for _, read := range reads {
		t.Run("DB-004 the owner reads its rows: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		})
		t.Run("DB-004 another project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	_, err := testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, projectID)
	require.NoError(t, err)
	for _, read := range reads {
		t.Run("DB-004 a soft-deleted project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
	}
}

// The role, member, policy and audit reads hold the project of the caller.
func TestScopedAccessReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	projectID := accProject(t, ctx, q)
	owner := scopedProject(projectID)
	other := scopedProject(accProject(t, ctx, q))

	role := accRole(t, ctx, q, projectID, "reader", "", "jobs:read")
	require.NoError(t, q.AssignMemberRole(ctx, &domain.ProjectMemberRole{ProjectID: projectID, UserID: "user-1", RoleID: role.ID}))
	require.NoError(t, q.CreateResourcePolicy(ctx, &domain.ResourcePolicy{
		ProjectID: projectID, ResourceType: "job", ResourceID: "job-1", UserID: "user-1", Actions: []string{"jobs:write"},
	}))
	require.NoError(t, q.CreateTagPolicy(ctx, &domain.TagPolicy{
		ProjectID: projectID, ResourceType: "job", UserID: "user-1", TagKey: "team", TagValue: "core", Actions: []string{"jobs:delete"},
	}))
	require.NoError(t, q.AppendAuditEvents(ctx, &domain.AuditEvent{
		ProjectID: projectID, ActorID: "user-1", ActorType: "user", Action: "job.create", ResourceType: "job", ResourceID: testutil.ID("job-audit"),
	}))

	reads := []struct {
		name  string
		count func(scope store.ProjectScope) (int, error)
	}{
		{"ListProjectRolesScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListProjectRolesScoped(ctx, scope, 10, nil)
			return len(rows), err
		}},
		{"ListProjectMembersScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListProjectMembersScoped(ctx, scope, 10, nil)
			return len(rows), err
		}},
		{"GetMemberRoleScoped", func(scope store.ProjectScope) (int, error) {
			row, err := q.GetMemberRoleScoped(ctx, scope, "user-1")
			if row == nil {
				return 0, err
			}
			return 1, err
		}},
		{"GetUserPermissionsScoped", func(scope store.ProjectScope) (int, error) {
			perms, err := q.GetUserPermissionsScoped(ctx, scope, "user-1")
			return len(perms), err
		}},
		{"GetUserPermissionsWithVersionScoped", func(scope store.ProjectScope) (int, error) {
			perms, _, err := q.GetUserPermissionsWithVersionScoped(ctx, scope, "user-1")
			return len(perms), err
		}},
		{"ListResourcePoliciesScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListResourcePoliciesScoped(ctx, scope, "job", "job-1", 10, nil)
			return len(rows), err
		}},
		{"GetResourcePoliciesScoped", func(scope store.ProjectScope) (int, error) {
			actions, err := q.GetResourcePoliciesScoped(ctx, scope, "job", "job-1", "user-1")
			return len(actions), err
		}},
		{"ListTagPoliciesScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListTagPoliciesScoped(ctx, scope, "job", "user-1", 10, nil)
			return len(rows), err
		}},
		{"GetTagPolicyActionsScoped", func(scope store.ProjectScope) (int, error) {
			actions, err := q.GetTagPolicyActionsScoped(ctx, scope, "job", "user-1", map[string]string{"team": "core"})
			return len(actions), err
		}},
		{"ListAuditEventsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListAuditEventsScoped(ctx, scope, "", "", "", 10, nil, nil, nil, false)
			return len(rows), err
		}},
	}
	for _, read := range reads {
		t.Run("DB-001 the owner reads its rows: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.NotZero(t, n)
		})
		t.Run("DB-002 another project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	_, err := testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, projectID)
	require.NoError(t, err)
	for _, read := range reads {
		t.Run("DB-004 a soft-deleted project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
	}
}

// The reads of a project's deployment versions and workflow policy hold the project of the caller.
func TestScopedDeploymentAndPolicyReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	projectID := accProject(t, ctx, q)
	owner := scopedProject(projectID)
	other := scopedProject(accProject(t, ctx, q))

	deployment := newDeployment(projectID, "production", "node")
	require.NoError(t, q.CreateDeploymentVersion(ctx, deployment))
	require.NoError(t, q.UpsertWorkflowPolicy(ctx, &domain.WorkflowPolicy{ProjectID: projectID, MaxFanOut: 4, MaxDepth: 3}))

	reads := []struct {
		name  string
		count func(scope store.ProjectScope) (int, error)
	}{
		{"GetDeploymentVersionScoped", func(scope store.ProjectScope) (int, error) {
			row, err := q.GetDeploymentVersionScoped(ctx, scope, deployment.ID)
			if errors.Is(err, store.ErrDeploymentVersionNotFound) {
				return 0, nil
			}
			if row == nil {
				return 0, err
			}
			return 1, err
		}},
		{"ListDeploymentVersionsScoped", func(scope store.ProjectScope) (int, error) {
			rows, err := q.ListDeploymentVersionsScoped(ctx, scope, "", 10, nil)
			return len(rows), err
		}},
		{"GetWorkflowPolicyByProjectScoped", func(scope store.ProjectScope) (int, error) {
			row, err := q.GetWorkflowPolicyByProjectScoped(ctx, scope)
			if row == nil {
				return 0, err
			}
			return 1, err
		}},
	}
	for _, read := range reads {
		t.Run("DB-001 the owner reads its rows: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Equal(t, 1, n)
		})
		t.Run("DB-002 another project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	_, err := testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, projectID)
	require.NoError(t, err)
	for _, read := range reads {
		t.Run("DB-004 a soft-deleted project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
	}
}

// The analytics, cost and approval reads hold the project of the caller: another project reads
// none of the rows, a call without a scope is refused, and a soft-deleted project reads none.
func TestScopedAnalyticsReadsHoldTheProject(t *testing.T) {
	ctx := context.Background()
	mustClean(t, ctx)
	q := mustStore(t)

	projectID := accProject(t, ctx, q)
	owner := scopedProject(projectID)
	other := scopedProject(accProject(t, ctx, q))

	mustCreateJob(t, ctx, q, projectID)
	hour := time.Now().UTC().Truncate(time.Hour)
	_, err := testDB.Pool.Exec(ctx, `
		INSERT INTO cost_stats_hourly (project_id, hour, compute_cost_microusd, run_count)
		VALUES ($1, $2, 20, 1)`, projectID, hour)
	require.NoError(t, err)

	from, to := hour.Add(-48*time.Hour), hour.Add(time.Hour)
	reads := []struct {
		name  string
		owned bool
		count func(scope store.ProjectScope) (int, error)
	}{
		{"GetPerformanceAnalyticsScoped", true, func(scope store.ProjectScope) (int, error) {
			row, err := q.GetPerformanceAnalyticsScoped(ctx, scope, 24)
			if row == nil {
				return 0, err
			}
			return row.HealthSummary.TotalJobs, err
		}},
		{"GetCostTrendsScoped", true, func(scope store.ProjectScope) (int, error) {
			rows, err := q.GetCostTrendsScoped(ctx, scope, from, to)
			return len(rows), err
		}},
		{"GetCostAnalyticsScoped", true, func(scope store.ProjectScope) (int, error) {
			row, err := q.GetCostAnalyticsScoped(ctx, scope, from, to)
			if row == nil {
				return 0, err
			}
			return int(row.RunCount), err
		}},
		{"GetTopCostsScoped", false, func(scope store.ProjectScope) (int, error) {
			rows, err := q.GetTopCostsScoped(ctx, scope, from, to, 10)
			return len(rows), err
		}},
		{"GetCostOutliersScoped", false, func(scope store.ProjectScope) (int, error) {
			rows, err := q.GetCostOutliersScoped(ctx, scope, from, to, 2)
			return len(rows), err
		}},
		{"GetApprovalStatsScoped", false, func(scope store.ProjectScope) (int, error) {
			row, err := q.GetApprovalStatsScoped(ctx, scope, from, to)
			if row == nil {
				return 0, err
			}
			return int(row.TotalRequested), err
		}},
	}
	for _, read := range reads {
		if read.owned {
			t.Run("DB-001 the owner reads its rows: "+read.name, func(t *testing.T) {
				n, err := read.count(owner)
				require.NoError(t, err)
				assert.Positive(t, n)
			})
		}
		t.Run("DB-002 another project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(other)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
		t.Run("DB-013 no scope is refused: "+read.name, func(t *testing.T) {
			_, err := read.count(store.ProjectScope{})
			require.ErrorIs(t, err, store.ErrMissingScope)
		})
	}

	_, err = testDB.Pool.Exec(ctx, `UPDATE projects SET deleted_at = now() WHERE id = $1`, projectID)
	require.NoError(t, err)
	for _, read := range reads {
		t.Run("DB-004 a soft-deleted project reads nothing: "+read.name, func(t *testing.T) {
			n, err := read.count(owner)
			require.NoError(t, err)
			assert.Zero(t, n)
		})
	}
}
