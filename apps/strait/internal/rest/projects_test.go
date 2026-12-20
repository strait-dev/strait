package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"strait/internal/domain"
	"strait/internal/store"
)

func TestHandleCreateProject_Success(t *testing.T) {
	t.Parallel()
	var created atomic.Bool
	ms := &APIStoreMock{
		ProvisionProjectFunc: func(_ context.Context, p *domain.Project, _ func(context.Context) error) (bool, error) {
			created.Store(true)
			p.ID = "proj-1"
			p.CreatedAt = time.Now()
			p.UpdatedAt = time.Now()
			return false, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"organization_id":"org-1","name":"My Project"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))
	require.Equal(t, http.StatusCreated,

		w.Code)
	require.True(
		t, created.Load(),
	)

	var p Project
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&p))
	require.Equal(t, "proj-1", p.ID)
	require.Equal(t, "org-1", p.OrganizationID)
	require.Equal(t, "My Project",
		p.Name,
	)
}

func TestHandleCreateProject_MissingFields_PROJ002(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	tests := []struct {
		name string
		body string
	}{
		{"missing_org_id", `{"name":"My Project"}`},
		{"missing_name", `{"organization_id":"org-1"}`},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			w := httptest.NewRecorder()
			srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", tc.body))
			require.Equal(t, http.StatusUnprocessableEntity,

				w.Code)
		})
	}
}

func TestHandleCreateProject_CallerSuppliedID(t *testing.T) {
	t.Parallel()
	// The mock has no function for a write, so one fails the test.
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	body := `{"id":"019b2f6e-8c1a-7d3e-9f40-5a6b7c8d9e0f","organization_id":"org-1","name":"My Project"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))

	require.Equal(t, http.StatusUnprocessableEntity, w.Code, "Strait generates project ids: %s", w.Body.String())
}

func TestHandleCreateProject_NameTooShort(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	body := `{"organization_id":"org-1","name":"X"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))
	require.Equal(t, http.StatusUnprocessableEntity,

		w.Code)
}

func TestHandleCreateProject_Idempotent(t *testing.T) {
	t.Parallel()
	var callCount atomic.Int32
	ms := &APIStoreMock{
		ProvisionProjectFunc: func(_ context.Context, p *domain.Project, _ func(context.Context) error) (bool, error) {
			callCount.Add(1)
			p.CreatedAt = time.Now()
			p.UpdatedAt = time.Now()
			return false, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"organization_id":"org-1","name":"My Project"}`
	for range 2 {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))
		require.Equal(t, http.StatusCreated,

			w.Code)
	}
	require.EqualValues(t, 2, callCount.
		Load())
}

func TestHandleCreateProject_StoreError(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		ProvisionProjectFunc: func(_ context.Context, _ *domain.Project, _ func(context.Context) error) (bool, error) {
			return false, errors.New("db error")
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"organization_id":"org-1","name":"My Project"}`
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", body))
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleGetProject_Success_PROJ006(t *testing.T) {
	t.Parallel()
	now := time.Now().Truncate(time.Second)
	ms := &APIStoreMock{
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			id := tenant.ProjectID()
			return &domain.Project{
				ID: id, OrgID: "org-1", Name: "Test",
				CreatedAt: now, UpdatedAt: now,
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/proj-1", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var p Project
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&p))
	require.Equal(t, "proj-1", p.ID)
}

func TestHandleGetProject_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetProjectFunc: func(_ context.Context, _ store.ProjectScope) (*domain.Project, error) {
			return nil, store.ErrProjectNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/nonexistent", ""))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

func TestHandleGetProject_StoreError(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetProjectFunc: func(_ context.Context, _ store.ProjectScope) (*domain.Project, error) {
			return nil, errors.New("db error")
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/proj-1", ""))
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestHandleListProjects_Success_PROJ007(t *testing.T) {
	t.Parallel()
	now := time.Now().Truncate(time.Second)
	ms := &APIStoreMock{
		ResolveOrgScopeFunc: orgScopeStub,
		ListProjectsByOrgFunc: func(_ context.Context, org store.OrgScope) ([]domain.Project, error) {
			orgID := org.OrgID()
			return []domain.Project{
				{ID: "p1", OrgID: orgID, Name: "Project 1", CreatedAt: now, UpdatedAt: now},
				{ID: "p2", OrgID: orgID, Name: "Project 2", CreatedAt: now, UpdatedAt: now},
			}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/?organization_id=org-1", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var page Page[domain.Project]
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&page))
	projects := page.Data
	require.Len(t,
		projects, 2)
}

func TestHandleListProjects_MissingOrgID(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/", ""))
	require.Equal(t, http.StatusBadRequest,

		w.Code)
}

func TestHandleListProjects_Empty(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		ResolveOrgScopeFunc: orgScopeStub,
		ListProjectsByOrgFunc: func(_ context.Context, _ store.OrgScope) ([]domain.Project, error) {
			return nil, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/?organization_id=org-1", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	var page Page[domain.Project]
	require.NoError(t, json.Unmarshal(w.Body.
		Bytes(),
		&page))
	projects := page.Data
	require.Empty(t,
		projects)
}

func TestHandleDeleteProject_Success(t *testing.T) {
	t.Parallel()
	var deleted atomic.Bool
	ms := &APIStoreMock{
		DeleteProjectFunc: func(_ context.Context, tenant store.ProjectScope) error {
			id := tenant.ProjectID()
			if id != "proj-1" {
				return fmt.Errorf("unexpected id: %s", id)
			}
			deleted.Store(true)
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v2/projects/proj-1", ""))
	require.Equal(t, http.StatusNoContent,

		w.Code)
	require.True(
		t, deleted.Load(),
	)
}

func TestHandleDeleteProject_NotFound(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		DeleteProjectFunc: func(_ context.Context, _ store.ProjectScope) error {
			return store.ErrProjectNotFound
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v2/projects/nonexistent", ""))
	require.Equal(t, http.StatusNotFound,

		w.Code)
}

func TestHandleDeleteProject_StoreError(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		DeleteProjectFunc: func(_ context.Context, _ store.ProjectScope) error {
			return errors.New("db error")
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v2/projects/proj-1", ""))
	require.Equal(t, http.StatusInternalServerError,

		w.Code)
}

func TestProjectEndpoints_RequireAuth(t *testing.T) {
	t.Parallel()
	srv := newTestServer(t, &APIStoreMock{}, &mockQueue{}, nil)

	endpoints := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v2/projects/"},
		{http.MethodGet, "/v2/projects/?organization_id=org-1"},
		{http.MethodGet, "/v2/projects/proj-1"},
		{http.MethodDelete, "/v2/projects/proj-1"},
	}

	for _, ep := range endpoints {
		t.Run(ep.method+" "+ep.path, func(t *testing.T) {
			t.Parallel()

			w := httptest.NewRecorder()
			r := httptest.NewRequestWithContext(t.Context(), ep.method, ep.path, nil)
			// No auth header
			srv.ServeHTTP(w, r)
			require.Equal(t, http.StatusUnauthorized,

				w.Code)
		})
	}
}

func TestProjectEndpoints_APIKey_CreateForbidden(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID:        "key-1",
				ProjectID: "proj-1",
				Scopes:    []string{domain.PermissionProjectsManage, domain.PermissionProjectsRead},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	body := `{"organization_id":"org-1","name":"New Project"}`
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v2/projects/", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer strait_testkey")
	req.Header.Set("Content-Type", "application/json")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,

		w.Code)
}

func TestProjectEndpoints_APIKey_ListForbidden(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID:        "key-1",
				ProjectID: "proj-1",
				Scopes:    []string{domain.PermissionProjectsRead},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/projects/?organization_id=org-1", nil)
	req.Header.Set("Authorization", "Bearer strait_testkey")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,

		w.Code)
}

func TestProjectEndpoints_APIKey_GetOwnProject(t *testing.T) {
	t.Parallel()
	now := time.Now().Truncate(time.Second)
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID:        "key-1",
				ProjectID: "proj-1",
				Scopes:    []string{domain.PermissionProjectsRead},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			id := tenant.ProjectID()
			return &domain.Project{ID: id, OrgID: "org-1", Name: "Test", CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Own project: allowed
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/projects/proj-1", nil)
	req.Header.Set("Authorization", "Bearer strait_testkey")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestProjectEndpoints_APIKey_GetCrossProjectForbidden(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID:        "key-1",
				ProjectID: "proj-1",
				Scopes:    []string{domain.PermissionProjectsRead},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// Different project: forbidden
	req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/projects/proj-OTHER", nil)
	req.Header.Set("Authorization", "Bearer strait_testkey")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,

		w.Code)
}

func TestProjectEndpoints_APIKey_DeleteCrossProjectForbidden(t *testing.T) {
	t.Parallel()
	ms := &APIStoreMock{
		GetAPIKeyByHashFunc: func(_ context.Context, _ string) (*domain.APIKey, error) {
			return &domain.APIKey{
				ID:        "key-1",
				ProjectID: "proj-1",
				Scopes:    []string{domain.PermissionProjectsManage},
			}, nil
		},
		TouchAPIKeyLastUsedFunc: func(_ context.Context, _ string) error { return nil },
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	req := httptest.NewRequestWithContext(t.Context(), http.MethodDelete, "/v2/projects/proj-OTHER", nil)
	req.Header.Set("Authorization", "Bearer strait_testkey")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,

		w.Code)
}

func TestProjectEndpoints_InternalSecret(t *testing.T) {
	t.Parallel()
	now := time.Now().Truncate(time.Second)
	ms := &APIStoreMock{
		ProvisionProjectFunc: func(_ context.Context, p *domain.Project, _ func(context.Context) error) (bool, error) {
			p.CreatedAt = now
			p.UpdatedAt = now
			return false, nil
		},
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			id := tenant.ProjectID()
			return &domain.Project{ID: id, OrgID: "org-1", Name: "Test", CreatedAt: now, UpdatedAt: now}, nil
		},
		ResolveOrgScopeFunc: orgScopeStub,
		ListProjectsByOrgFunc: func(_ context.Context, _ store.OrgScope) ([]domain.Project, error) {
			return []domain.Project{}, nil
		},
		DeleteProjectFunc: func(_ context.Context, _ store.ProjectScope) error {
			return nil
		},
	}
	srv := newTestServer(t, ms, &mockQueue{}, nil)

	// POST create
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodPost, "/v2/projects/", `{"organization_id":"o1","name":"Test"}`))
	require.Equal(t, http.StatusCreated,

		w.Code)

	// GET list
	w = httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/?organization_id=o1", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	// GET single
	w = httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v2/projects/p1", ""))
	require.Equal(t, http.StatusOK,
		w.Code,
	)

	// DELETE
	w = httptest.NewRecorder()
	srv.ServeHTTP(w, authedRequest(http.MethodDelete, "/v2/projects/p1", ""))
	require.Equal(t, http.StatusNoContent,

		w.Code)
}

func TestGetProject_InternalSecret_CrossOrgForbidden_PROJ009(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{
		"proj-A": "org-A",
		"proj-B": "org-B",
	}
	ms := &APIStoreMock{
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			id := tenant.ProjectID()
			return &domain.Project{ID: id, OrgID: "org-B", Name: "Test"}, nil
		},
	}
	srv := newUsageTestServerFull(t, usageTestServerOpts{
		store: withProjectOrgs(ms, orgs),
	})
	req := internalSecretRequestWithProject(http.MethodGet, "/v2/projects/proj-B", "", "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,

		w.Code)
}

func TestGetProject_InternalSecret_SameOrgAllowed(t *testing.T) {
	t.Parallel()
	now := time.Now().Truncate(time.Second)
	orgs := map[string]string{
		"proj-A":  "org-A",
		"proj-A2": "org-A",
	}
	ms := &APIStoreMock{
		GetProjectFunc: func(_ context.Context, tenant store.ProjectScope) (*domain.Project, error) {
			id := tenant.ProjectID()
			return &domain.Project{ID: id, OrgID: "org-A", Name: "Test", CreatedAt: now, UpdatedAt: now}, nil
		},
	}
	srv := newUsageTestServerFull(t, usageTestServerOpts{
		store: withProjectOrgs(ms, orgs),
	})
	req := internalSecretRequestWithProject(http.MethodGet, "/v2/projects/proj-A2", "", "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK,
		w.Code,
	)
}

func TestDeleteProject_InternalSecret_CrossOrgForbidden(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{
		"proj-A": "org-A",
		"proj-B": "org-B",
	}
	ms := &APIStoreMock{
		DeleteProjectFunc: func(_ context.Context, _ store.ProjectScope) error {
			require.Fail(t,

				"delete should not be called for cross-org access")
			return nil
		},
	}
	srv := newUsageTestServerFull(t, usageTestServerOpts{
		store: withProjectOrgs(ms, orgs),
	})
	req := internalSecretRequestWithProject(http.MethodDelete, "/v2/projects/proj-B", "", "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusForbidden,

		w.Code)
}

func TestDeleteProject_InternalSecret_SameOrgAllowed(t *testing.T) {
	t.Parallel()
	orgs := map[string]string{
		"proj-A":  "org-A",
		"proj-A2": "org-A",
	}
	ms := &APIStoreMock{
		DeleteProjectFunc: func(_ context.Context, _ store.ProjectScope) error {
			return nil
		},
	}
	srv := newUsageTestServerFull(t, usageTestServerOpts{
		store: withProjectOrgs(ms, orgs),
	})
	req := internalSecretRequestWithProject(http.MethodDelete, "/v2/projects/proj-A2", "", "proj-A")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent,

		w.Code)
}
