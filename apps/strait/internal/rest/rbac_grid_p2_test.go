package rest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/domain"
)

// rbacGridWant is the role table written out independently of
// domain.BuiltInRolePermissions: the grid compares the live table and the live
// middleware decision against it, so a permission added to a role by accident
// fails here.
var rbacGridWant = map[string][]string{
	"admin": {domain.PermissionAll},
	"operator": {
		domain.PermissionJobsRead, domain.PermissionJobsWrite, domain.PermissionJobsTrigger,
		domain.PermissionPipelinesRead, domain.PermissionPipelinesWrite, domain.PermissionPipelinesTrigger,
		domain.PermissionWorkflowsRead, domain.PermissionWorkflowsWrite, domain.PermissionWorkflowsTrigger,
		domain.PermissionRunsRead, domain.PermissionRunsWrite, domain.PermissionDeadLettersRead, domain.PermissionDeadLettersReplay,
		domain.PermissionSchedulesRead, domain.PermissionSchedulesWrite, domain.PermissionEventsRead, domain.PermissionEventsWrite, domain.PermissionEventsSend,
		domain.PermissionApprovalsRead, domain.PermissionApprovalsDecide, domain.PermissionEnvironmentsRead, domain.PermissionEnvironmentsWrite, domain.PermissionSecretsRead,
		domain.PermissionDeploymentsRead, domain.PermissionDeploymentsWrite, domain.PermissionNotificationsRead, domain.PermissionNotificationsWrite, domain.PermissionLogDrainsRead,
		domain.PermissionWorkersRead, domain.PermissionWorkersWrite, domain.PermissionUsageRead, domain.PermissionStatsRead, domain.PermissionProjectsRead,
	},
	"viewer": {
		domain.PermissionJobsRead, domain.PermissionPipelinesRead, domain.PermissionWorkflowsRead, domain.PermissionRunsRead, domain.PermissionDeadLettersRead,
		domain.PermissionSchedulesRead, domain.PermissionEventsRead, domain.PermissionApprovalsRead, domain.PermissionEnvironmentsRead, domain.PermissionDeploymentsRead,
		domain.PermissionNotificationsRead, domain.PermissionLogDrainsRead, domain.PermissionWorkersRead, domain.PermissionUsageRead, domain.PermissionStatsRead, domain.PermissionProjectsRead,
	},
	"triggerer": {
		domain.PermissionJobsRead, domain.PermissionJobsTrigger, domain.PermissionPipelinesRead, domain.PermissionPipelinesTrigger, domain.PermissionWorkflowsRead, domain.PermissionWorkflowsTrigger,
		domain.PermissionRunsRead, domain.PermissionDeadLettersRead, domain.PermissionSchedulesRead, domain.PermissionEventsRead, domain.PermissionEventsSend, domain.PermissionApprovalsRead,
		domain.PermissionEnvironmentsRead, domain.PermissionDeploymentsRead, domain.PermissionNotificationsRead, domain.PermissionLogDrainsRead, domain.PermissionWorkersRead, domain.PermissionUsageRead, domain.PermissionProjectsRead,
	},
}

// rbacGridResources are the route parameters resourceFromRequest maps to a
// resource type, plus the no-resource case.
var rbacGridResources = []struct{ name, param string }{
	{"none", ""},
	{"job", pathParamJobID},
	{"pipeline", pathParamPipelineID},
	{"run", pathParamRunID},
}

func TestSystemRoleGridP2(t *testing.T) {
	t.Parallel()

	t.Run("ACC-101 the live role table equals the documented role table", func(t *testing.T) {
		t.Parallel()
		require.Len(t, domain.BuiltInRolePermissions, len(rbacGridWant))
		for role, want := range rbacGridWant {
			got := slices.Clone(domain.BuiltInRolePermissions[role])
			wantSorted := slices.Clone(want)
			sort.Strings(got)
			sort.Strings(wantSorted)
			assert.Equal(t, wantSorted, got, "role %s", role)
		}
	})

	t.Run("ACC-101 ACC-102 ACC-151 every role against every permission against every resource type matches the role table", func(t *testing.T) {
		t.Parallel()

		var perms []string
		for _, scope := range domain.Permissions() {
			if scope != domain.PermissionAll {
				perms = append(perms, scope)
			}
		}
		sort.Strings(perms)
		require.NotEmpty(t, perms)

		for role, held := range rbacGridWant {
			ms := &APIStoreMock{
				GetUserPermissionsFunc: func(_ context.Context, _, _ string) ([]string, error) {
					return slices.Clone(held), nil
				},
				GetResourcePoliciesFunc: func(_ context.Context, _, _, _, _ string) ([]string, error) { return nil, nil },
				GetJobFunc:              func(_ context.Context, id string) (*domain.Job, error) { return &domain.Job{ID: id}, nil },
				GetPipelineFunc:         func(_ context.Context, id string) (*domain.Pipeline, error) { return &domain.Pipeline{ID: id}, nil },
			}
			srv := newTestServer(t, ms, nil, nil)
			for _, res := range rbacGridResources {
				for _, perm := range perms {
					want := slices.Contains(held, domain.PermissionAll) || slices.Contains(held, perm)
					handler := srv.requirePermission(perm)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
						w.WriteHeader(http.StatusOK)
					}))
					r := userCtx(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil), "proj_1", "user_"+role)
					if res.param != "" {
						rctx := chi.NewRouteContext()
						rctx.URLParams.Add(res.param, "res-1")
						r = r.WithContext(context.WithValue(r.Context(), chi.RouteCtxKey, rctx))
					}
					w := httptest.NewRecorder()
					handler.ServeHTTP(w, r)
					got := w.Code == http.StatusOK
					if got != want {
						t.Errorf("role=%s perm=%s resource=%s: allowed=%v want %v (status %d)", role, perm, res.name, got, want, w.Code)
					}
					if !want {
						assert.Equal(t, http.StatusForbidden, w.Code, "role=%s perm=%s resource=%s", role, perm, res.name)
					}
				}
			}
		}
	})
}
