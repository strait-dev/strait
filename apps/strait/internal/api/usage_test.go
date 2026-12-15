package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/insights"
	"strait/internal/store"
	"strait/internal/usage"
)

// withProjectOrgs makes the store resolve each project to the organization in
// orgs. A project that is not listed is reported as not found, which is how a
// deleted project looks to the handlers. When the store already has a
// GetProjectFunc it is wrapped: the original result is kept and only the
// organization is overridden.
func withProjectOrgs(ms *APIStoreMock, orgs map[string]string) *APIStoreMock {
	inner := ms.GetProjectFunc
	ms.GetProjectFunc = func(ctx context.Context, tenant store.ProjectScope) (*domain.Project, error) {
		id := tenant.ProjectID()
		org, ok := orgs[id]
		if !ok {
			return nil, store.ErrProjectNotFound
		}
		var p *domain.Project
		if inner != nil {
			got, err := inner(ctx, tenant)
			if err != nil {
				return nil, err
			}
			cp := *got
			p = &cp
		} else {
			p = &domain.Project{ID: id, Name: id}
		}
		p.OrgID = org
		return p, nil
	}
	return ms
}

// mockCostService is an in-memory CostService.
type mockCostService struct {
	history      []usage.CostHistoryEntry
	projectCosts []usage.ProjectCostEntry
	exportData   []byte
	exportErr    error
}

func (m *mockCostService) GetCostHistory(_ context.Context, _ string, _, _ time.Time) ([]usage.CostHistoryEntry, error) {
	if m.history != nil {
		return m.history, nil
	}
	return []usage.CostHistoryEntry{}, nil
}

func (m *mockCostService) GetProjectCosts(_ context.Context, _ string, _, _ time.Time) ([]usage.ProjectCostEntry, error) {
	if m.projectCosts != nil {
		return m.projectCosts, nil
	}
	return []usage.ProjectCostEntry{}, nil
}

func (m *mockCostService) ExportCostCSV(_ context.Context, _ string, _, _ time.Time) ([]byte, error) {
	if m.exportErr != nil {
		return nil, m.exportErr
	}
	if m.exportData != nil {
		return m.exportData, nil
	}
	return []byte("date,project,runs\n"), nil
}

// mockBudgetService is an in-memory BudgetService that records what reached it.
type mockBudgetService struct {
	BudgetService

	month      *domain.CostBudget
	spent      int64
	err        error
	projectSet []domain.CostBudget
	orgSet     []domain.CostBudget
	deleted    []string
	timezones  []string
	approvals  []usage.BudgetApprover
}

func (m *mockBudgetService) SetProjectBudget(_ context.Context, scope store.ProjectScope, budget domain.CostBudget) (domain.CostBudget, error) {
	if m.err != nil {
		return domain.CostBudget{}, m.err
	}
	budget.ProjectID, budget.ID = scope.ProjectID(), "budget-1"
	m.projectSet = append(m.projectSet, budget)
	return budget, nil
}

func (m *mockBudgetService) ListProjectBudgets(context.Context, store.ProjectScope) ([]usage.BudgetStatus, error) {
	return nil, m.err
}

func (m *mockBudgetService) ProjectMonth(context.Context, store.ProjectScope) (*domain.CostBudget, int64, error) {
	return m.month, m.spent, m.err
}

func (m *mockBudgetService) DeleteProjectBudget(_ context.Context, _ store.ProjectScope, id string) error {
	m.deleted = append(m.deleted, id)
	return m.err
}

func (m *mockBudgetService) SetOrgBudget(_ context.Context, scope store.OrgScope, budget domain.CostBudget) (domain.CostBudget, error) {
	budget.OrganizationID, budget.ID = scope.OrgID(), "budget-1"
	m.orgSet = append(m.orgSet, budget)
	return budget, m.err
}

func (m *mockBudgetService) ListOrgBudgets(context.Context, store.OrgScope) ([]domain.CostBudget, error) {
	return m.orgSet, m.err
}

func (m *mockBudgetService) DeleteOrgBudget(_ context.Context, _ store.OrgScope, id string) error {
	m.deleted = append(m.deleted, id)
	return m.err
}

func (m *mockBudgetService) OrgTimezone(context.Context, store.OrgScope) (string, error) {
	return "UTC", m.err
}

func (m *mockBudgetService) SetOrgTimezone(_ context.Context, _ store.OrgScope, timezone string) error {
	m.timezones = append(m.timezones, timezone)
	return m.err
}

func (m *mockBudgetService) Approve(_ context.Context, _ store.ProjectScope, _ string, approver usage.BudgetApprover) error {
	m.approvals = append(m.approvals, approver)
	return m.err
}

// mockAnomalyService is an in-memory AnomalyService.
type mockAnomalyService struct {
	alerts   []insights.AnomalyAlert
	setErr   error
	setCalls int
	setFloor *int64
}

func (m *mockAnomalyService) DetectAnomalies(_ context.Context, _ string) ([]insights.AnomalyAlert, error) {
	if m.alerts != nil {
		return m.alerts, nil
	}
	return []insights.AnomalyAlert{}, nil
}

func (m *mockAnomalyService) GetAnomalyConfig(_ context.Context, _ string) (*insights.AnomalyConfigResponse, error) {
	return &insights.AnomalyConfigResponse{WarningThreshold: 3.0, CriticalThreshold: 10.0, MinAmountMicroUSD: 1_000_000}, nil
}

func (m *mockAnomalyService) SetAnomalyConfig(_ context.Context, _ string, _, _ float64, floor *int64) error {
	m.setCalls++
	m.setFloor = floor
	return m.setErr
}

type usageTestServerOpts struct {
	costSvc    CostService
	anomalySvc AnomalyService
	usageSvc   UsageReader
	budgetSvc  BudgetService
	store      *APIStoreMock
	config     *config.Config
}

func newBudgetTestServer(t *testing.T, ms *APIStoreMock, budgets *mockBudgetService) *Server {
	t.Helper()
	return newUsageTestServerFull(t, usageTestServerOpts{store: ms, budgetSvc: budgets})
}

// newUsageTestServer builds a server with the given store and cost service.
func newUsageTestServer(t *testing.T, ms *APIStoreMock, costSvc CostService) *Server {
	t.Helper()
	return newUsageTestServerFull(t, usageTestServerOpts{store: ms, costSvc: costSvc})
}

func newUsageTestServerFull(t *testing.T, opts usageTestServerOpts) *Server {
	t.Helper()
	cfg := opts.config
	if cfg == nil {
		cfg = &config.Config{
			InternalSecret:      "test-secret-value",
			MaxBulkTriggerItems: 500,
			JWTSigningKey:       testJWTSigningKey,
		}
	}
	ms := opts.store
	if ms == nil {
		ms = &APIStoreMock{}
	}
	if ms.ResolveOrgScopeFunc == nil {
		ms.ResolveOrgScopeFunc = orgScopeStub
	}
	if ms.ListProjectsByOrgFunc == nil {
		ms.ListProjectsByOrgFunc = func(_ context.Context, _ store.OrgScope) ([]domain.Project, error) {
			return nil, nil
		}
	}
	if ms.GetProjectFunc == nil {
		ms.GetProjectFunc = func(_ context.Context, _ store.ProjectScope) (*domain.Project, error) {
			return nil, store.ErrProjectNotFound
		}
	}
	deps := ServerDeps{
		Config: cfg,
		Store:  ms,
		Queue:  &mockQueue{},
	}
	if opts.costSvc != nil {
		deps.CostService = opts.costSvc
	}
	if opts.anomalySvc != nil {
		deps.AnomalyService = opts.anomalySvc
	}
	if opts.usageSvc != nil {
		deps.UsageReader = opts.usageSvc
	}
	if opts.budgetSvc != nil {
		deps.BudgetService = opts.budgetSvc
	}
	srv := NewServer(deps)
	closeOnCleanup(t, srv)
	return srv
}

const usageTestOIDCUserID = "user-oidc-1"

// apiKeyRequest creates an HTTP request with API key context (scopes + project).
func apiKeyRequest(method, url, body, projectID string) *http.Request {
	return apiKeyRequestWithScopes(method, url, body, projectID, []string{"*"})
}

func apiKeyRequestWithScopes(method, url, body, projectID string, scopes []string) *http.Request {
	var req *http.Request
	if body != "" {
		req = httptest.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequestWithContext(context.Background(), method, url, nil)
	}
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	ctx := context.WithValue(req.Context(), ctxScopesKey, scopes)
	ctx = context.WithValue(ctx, ctxProjectIDKey, projectID)
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxActorIDKey, "apikey:test-key")
	return req.WithContext(ctx)
}

func newOIDCUsageTestServer(
	t *testing.T,
	opts usageTestServerOpts,
	getUserPermissions func(context.Context, string, string) ([]string, error),
) (srv *Server, bearer string) {
	t.Helper()

	key, pubPEM := mustOIDCKeyPair(t)
	token := mustSignOIDCToken(t, key, jwt.RegisteredClaims{
		Subject:   usageTestOIDCUserID,
		Issuer:    "https://issuer.example",
		Audience:  []string{"strait-api"},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
	})

	ms := opts.store
	if ms == nil {
		ms = &APIStoreMock{}
	}
	ms.GetUserPermissionsFunc = getUserPermissions
	if ms.UserHasProjectAccessFunc == nil {
		ms.UserHasProjectAccessFunc = func(_ context.Context, _, _ string) (bool, error) {
			return true, nil
		}
	}

	opts.store = ms
	opts.config = &config.Config{
		InternalSecret:      "test-secret-value",
		MaxBulkTriggerItems: 500,
		JWTSigningKey:       testJWTSigningKey,
		OIDCEnabled:         true,
		OIDCIssuer:          "https://issuer.example",
		OIDCAudience:        "strait-api",
		OIDCPublicKeyPEM:    string(pubPEM),
	}

	return newUsageTestServerFull(t, opts), token
}

func oidcRequest(method, url, body, token, projectID string) *http.Request {
	var req *http.Request
	if body != "" {
		req = httptest.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequestWithContext(context.Background(), method, url, nil)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if projectID != "" {
		req.Header.Set("X-Project-Id", projectID)
	}
	return req
}

// internalSecretRequestWithProject creates an internal-secret request with a
// project ID in the context, simulating an internal caller with project scope.
// Uses the X-Project-Id header so the auth middleware sets the correct context.
func internalSecretRequestWithProject(method, url, body, projectID string) *http.Request {
	var req *http.Request
	if body != "" {
		req = httptest.NewRequestWithContext(context.Background(), method, url, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequestWithContext(context.Background(), method, url, nil)
	}
	req.Header.Set("X-Internal-Secret", "test-secret-value")
	if projectID != "" {
		req.Header.Set("X-Project-Id", projectID)
	}
	return req
}

const usageHistoryQuery = "&from=2025-01-01&to=2025-01-31"

func TestUsageEndpoint_APIKey_CrossTenantForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}), &mockCostService{})

		req := apiKeyRequest(http.MethodGet, "/v1/usage/history?org_id=org-B"+usageHistoryQuery, "", "proj-1")

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUsageEndpoint_APIKey_SameTenantAllowed(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}), &mockCostService{
			history: []usage.CostHistoryEntry{{Date: "2025-01-01"}},
		})

		req := apiKeyRequest(http.MethodGet, "/v1/usage/history?org_id=org-A"+usageHistoryQuery, "", "proj-1")

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)

		var resp []usage.CostHistoryEntry
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &resp))
		require.Len(t, resp, 1)
	})
}

func TestUsageEndpoint_InternalSecret_AllowsAnyOrg(t *testing.T) {
	t.Parallel()

	srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})

	// Internal secret auth: no scopes in context (scopesFromContext returns nil).
	req := authedRequest(http.MethodGet, "/v1/usage/history?org_id=any-org"+usageHistoryQuery, "")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
}

func TestUsageEndpoint_NotConfigured(t *testing.T) {
	t.Parallel()

	srv := newUsageTestServer(t, &APIStoreMock{}, nil)

	req := authedRequest(http.MethodGet, "/v1/usage/history?org_id=org-1"+usageHistoryQuery, "")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotImplemented, w.Code)
}

func TestGetUsageHistory_Success(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
		req := authedRequest(http.MethodGet, "/v1/usage/history?org_id=org-1"+usageHistoryQuery, "")

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	})
}

func TestGetUsageHistory_MissingParams(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})

		tests := []struct {
			name string
			url  string
		}{
			{"missing_from", "/v1/usage/history?org_id=org-1&to=2025-01-31"},
			{"missing_to", "/v1/usage/history?org_id=org-1&from=2025-01-01"},
			{"missing_org_id", "/v1/usage/history?from=2025-01-01&to=2025-01-31"},
		}

		for _, tc := range tests {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()

				w := httptest.NewRecorder()
				srv.ServeHTTP(w, authedRequest(http.MethodGet, tc.url, ""))
				require.Equal(t, http.StatusBadRequest, w.Code)
			})
		}
	})
}

func TestGetProjectCosts_Success(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
		req := authedRequest(http.MethodGet, "/v1/usage/projects?org_id=org-1"+usageHistoryQuery, "")

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	})
}

func TestExportCSV_ReturnsValidCSV(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
		req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1"+usageHistoryQuery, "")

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
		assert.Equal(t, "text/csv", w.Header().Get("Content-Type"))
		assert.NotEmpty(t, w.Header().Get("Content-Disposition"))
	})
}

func TestAnomalyAlerts_NoHistoryReturnsEmpty(t *testing.T) {
	t.Parallel()

	srv := newUsageTestServerFull(t, usageTestServerOpts{anomalySvc: &mockAnomalyService{}})
	req := authedRequest(http.MethodGet, "/v1/usage/anomalies?org_id=org-1", "")

	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)

	var alerts []insights.AnomalyAlert
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &alerts))
	assert.Empty(t, alerts)
}

func TestAnomalyEndpoints_NotConfigured(t *testing.T) {
	t.Parallel()

	srv := newUsageTestServerFull(t, usageTestServerOpts{})
	for _, url := range []string{"/v1/usage/anomalies?org_id=org-1", "/v1/anomaly-config?org_id=org-1"} {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, url, ""))
		require.Equal(t, http.StatusNotImplemented, w.Code, url)
	}
}

func TestGetUsageHistory_APIKey_CrossTenantForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}), &mockCostService{})

		req := apiKeyRequest(http.MethodGet, "/v1/usage/history?org_id=org-B"+usageHistoryQuery, "", "proj-1")

		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUsageEndpoint_OIDC_NoRoleForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv, token := newOIDCUsageTestServer(t, usageTestServerOpts{
			store:   withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}),
			costSvc: &mockCostService{},
		}, func(_ context.Context, _, _ string) ([]string, error) {
			return nil, nil
		})

		req := oidcRequest(http.MethodGet, "/v1/usage/history?org_id=org-A"+usageHistoryQuery, "", token, "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUsageEndpoint_OIDC_ProjectReadRoleForbiddenForOrgRead(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv, token := newOIDCUsageTestServer(t, usageTestServerOpts{
			store:   withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}),
			costSvc: &mockCostService{},
		}, func(_ context.Context, projectID, userID string) ([]string, error) {
			require.False(t, projectID != "proj-1" || userID != usageTestOIDCUserID)

			return []string{domain.ScopeProjectsRead}, nil
		})

		req := oidcRequest(http.MethodGet, "/v1/usage/history?org_id=org-A"+usageHistoryQuery, "", token, "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUsageEndpoint_OIDC_MismatchedOrgForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv, token := newOIDCUsageTestServer(t, usageTestServerOpts{
			store:   withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}),
			costSvc: &mockCostService{},
		}, func(_ context.Context, _, _ string) ([]string, error) {
			return []string{domain.ScopeProjectsRead}, nil
		})

		req := oidcRequest(http.MethodGet, "/v1/usage/history?org_id=org-B"+usageHistoryQuery, "", token, "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUsageEndpoint_OIDC_MissingProjectContextForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv, token := newOIDCUsageTestServer(t, usageTestServerOpts{
			costSvc: &mockCostService{},
		}, func(_ context.Context, _, _ string) ([]string, error) {
			return []string{domain.ScopeProjectsRead}, nil
		})

		req := oidcRequest(http.MethodGet, "/v1/usage/history?org_id=org-A"+usageHistoryQuery, "", token, "")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUsageEndpoint_OIDC_DeletedProjectContextForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		// The project is not in the org map, so the store reports it as not found.
		srv, token := newOIDCUsageTestServer(t, usageTestServerOpts{
			store:   withProjectOrgs(&APIStoreMock{}, map[string]string{}),
			costSvc: &mockCostService{},
		}, func(_ context.Context, _, _ string) ([]string, error) {
			return []string{domain.ScopeProjectsRead}, nil
		})

		req := oidcRequest(http.MethodGet, "/v1/usage/history?org_id=org-A"+usageHistoryQuery, "", token, "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestAnomalyConfig_OIDC_ReadRoleCannotMutate(t *testing.T) {
	t.Parallel()

	t.Run("INS-074 anomaly config reads need the read role and writes need more", func(t *testing.T) {
		t.Parallel()

		anomalySvc := &mockAnomalyService{}
		srv, token := newOIDCUsageTestServer(t, usageTestServerOpts{
			store:      withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}),
			anomalySvc: anomalySvc,
		}, func(_ context.Context, _, _ string) ([]string, error) {
			return []string{domain.ScopeProjectsRead}, nil
		})

		req := oidcRequest(http.MethodPut, "/v1/anomaly-config?org_id=org-A", `{"warning_threshold":3,"critical_threshold":10}`, token, "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
		require.Zero(t, anomalySvc.setCalls)
	})
}

func TestUsageEndpoint_APIKey_ReadScopeRequired(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}), &mockCostService{})

		req := apiKeyRequestWithScopes(http.MethodGet, "/v1/usage/history?org_id=org-A"+usageHistoryQuery, "", "proj-1", []string{domain.ScopeJobsRead})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUsageEndpoint_APIKey_ReadScopeAllowed(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}), &mockCostService{})

		req := apiKeyRequestWithScopes(http.MethodGet, "/v1/usage/history?org_id=org-A"+usageHistoryQuery, "", "proj-1", []string{domain.ScopeProjectsRead})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	})
}

// Project budget cross-tenant tests.

func TestGetProjectBudget_InternalSecret_CrossOrgForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A", "proj-B": "org-B"}), &mockBudgetService{})
		req := internalSecretRequestWithProject(http.MethodGet, "/v1/project-budget?project_id=proj-B", "", "proj-A")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestGetProjectBudget_InternalSecret_SameOrgAllowed(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A", "proj-A2": "org-A"}), &mockBudgetService{})
		req := internalSecretRequestWithProject(http.MethodGet, "/v1/project-budget?project_id=proj-A2", "", "proj-A")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	})
}

func TestGetProjectBudget_APIKey_CrossOrgForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A", "proj-B": "org-B"}), &mockBudgetService{})
		// Use X-Project-Id header to ensure the caller's project context is proj-A,
		// not overwritten by the project_id query param in the auth middleware.
		req := apiKeyRequest(http.MethodGet, "/v1/project-budget?project_id=proj-B", "", "proj-A")
		req.Header.Set("X-Project-Id", "proj-A")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestGetProjectBudget_APIKey_SameOrgAllowed(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A"}), &mockBudgetService{})
		req := apiKeyRequest(http.MethodGet, "/v1/project-budget?project_id=proj-A", "", "proj-A")
		req.Header.Set("X-Project-Id", "proj-A")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	})
}

func TestUpdateProjectBudget_InternalSecret_CrossOrgForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{}
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A", "proj-B": "org-B"}), svc)
		body := `{"project_id":"proj-B","budget_microusd":1000000,"action":"notify"}`
		req := internalSecretRequestWithProject(http.MethodPut, "/v1/project-budget", body, "proj-A")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
		require.Empty(t, svc.projectSet, "a cross-org write must not reach the service")
	})
}

func TestUpdateProjectBudget_InternalSecret_SameOrgAllowed(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{}
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A"}), svc)
		body := `{"project_id":"proj-A","budget_microusd":1000000,"action":"notify"}`
		req := internalSecretRequestWithProject(http.MethodPut, "/v1/project-budget", body, "proj-A")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, []domain.CostBudget{{
			ID: "budget-1", ProjectID: "proj-A", Scope: domain.CostBudgetProject, Period: domain.CostPeriodMonth,
			LimitMicroUSD: 1000000, OnBreach: domain.CostBudgetWarn,
		}}, svc.projectSet)
	})
}

// Edge cases.

func TestGetProjectBudget_NoProjectContext_BadRequest(t *testing.T) {
	t.Parallel()
	srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A"}), &mockBudgetService{})
	// Internal secret with no project_id at all: should get 400 (missing param).
	req := authedRequest(http.MethodGet, "/v1/project-budget", "")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusBadRequest, w.Code)
}

func TestGetProjectBudget_NonexistentProject_Forbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A"}), &mockBudgetService{})
		req := internalSecretRequestWithProject(http.MethodGet, "/v1/project-budget?project_id=proj-nonexistent", "", "proj-A")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestUpdateProjectBudget_EmptyProjectID_BadRequest(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, &APIStoreMock{}, &mockBudgetService{})
		body := `{"project_id":"","budget_microusd":1000000,"action":"notify"}`
		req := authedRequest(http.MethodPut, "/v1/project-budget", body)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest, w.Code)
	})
}

func TestUpdateProjectBudget_MissingBody_BadRequest(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, &APIStoreMock{}, &mockBudgetService{})
		req := authedRequest(http.MethodPut, "/v1/project-budget", "")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest, w.Code)
	})
}

// A caller that carries a project context but whose project cannot be
// resolved is refused: the org check fails closed.
func TestProjectBudget_UnresolvableCallerProject_Forbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, &APIStoreMock{}, &mockBudgetService{})
		req := internalSecretRequestWithProject(http.MethodGet, "/v1/project-budget?project_id=proj-A", "", "proj-caller")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestProjectBudget_StoreErrorFailsClosed(t *testing.T) {
	t.Parallel()

	t.Run("USE-072 project budget read and change are limited to the caller org", func(t *testing.T) {
		t.Parallel()
		ms := &APIStoreMock{
			GetProjectFunc: func(context.Context, store.ProjectScope) (*domain.Project, error) {
				return nil, errors.New("store down")
			},
		}
		srv := newBudgetTestServer(t, ms, &mockBudgetService{})
		req := authedRequest(http.MethodGet, "/v1/project-budget?project_id=proj-A", "")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusInternalServerError, w.Code)
	})
}

func TestExportUsage_DefaultFormat_CSV(t *testing.T) {
	t.Parallel()
	srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})

	req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1&from=2026-01-01&to=2026-01-31", "")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "text/csv", w.Header().Get("Content-Type"))
}

func TestExportUsage_InvalidFormat(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})

		for _, format := range []string{"xml", "pdf"} {
			req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1&from=2026-01-01&to=2026-01-31&format="+format, "")
			w := httptest.NewRecorder()
			srv.ServeHTTP(w, req)
			require.Equal(t, http.StatusBadRequest, w.Code, format)
		}
	})
}

func TestExportUsage_RowLimitExceededReturns413(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()

		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{exportErr: usage.ErrUsageExportTooLarge})
		req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1&from=2026-01-01&to=2026-01-31&format=csv", "")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusRequestEntityTooLarge, w.Code)
	})
}

func TestExportUsage_CSV_ExplicitFormat(t *testing.T) {
	t.Parallel()
	srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
	req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1&from=2026-01-01&to=2026-01-31&format=csv", "")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, "text/csv", w.Header().Get("Content-Type"))
	assert.Equal(t, "attachment; filename=usage_org-1.csv", w.Header().Get("Content-Disposition"))
}

func TestExportUsage_ContentDispositionStripsHeaderCharacters(t *testing.T) {
	t.Parallel()

	srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
	req := authedRequest(http.MethodGet,
		"/v1/usage/export?org_id=org%22%3Bfilename%3Devil%0D%0AX-Test%3A1&from=2026-01-01&to=2026-01-31", "")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code)
	got := w.Header().Get("Content-Disposition")
	assert.NotContains(t, got, `"`)
	assert.NotContains(t, got, "\r")
	assert.NotContains(t, got, "\n")
	assert.Equal(t, "attachment; filename=usage_org__filename_evil__X-Test_1.csv", got)
}

func TestExportUsage_MissingOrgID(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
		req := authedRequest(http.MethodGet, "/v1/usage/export?from=2026-01-01&to=2026-01-31", "")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest, w.Code)
	})
}

func TestExportUsage_MissingDateRange(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
		req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1", "")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest, w.Code)
	})
}

func TestExportUsage_APIKey_CrossTenantForbidden(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}), &mockCostService{})
		req := apiKeyRequest(http.MethodGet, "/v1/usage/export?org_id=org-B&from=2026-01-01&to=2026-01-31&format=csv", "", "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusForbidden, w.Code)
	})
}

func TestExportUsage_APIKey_SameTenantAllowed(t *testing.T) {
	t.Parallel()

	t.Run("USE-113 usage, history, export, and cost reads stay inside the caller org", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-1": "org-A"}), &mockCostService{})
		req := apiKeyRequest(http.MethodGet, "/v1/usage/export?org_id=org-A&from=2026-01-01&to=2026-01-31&format=csv", "", "proj-1")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code)
	})
}

func TestExportUsage_NotConfigured(t *testing.T) {
	t.Parallel()
	srv := newUsageTestServer(t, &APIStoreMock{}, nil)
	req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1&from=2026-01-01&to=2026-01-31", "")
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotImplemented, w.Code)
}

func TestExportUsage_InvalidDateRange(t *testing.T) {
	t.Parallel()

	t.Run("USE-114 bad dates, formats, and oversized exports are rejected", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServer(t, &APIStoreMock{}, &mockCostService{})
		// to before from
		req := authedRequest(http.MethodGet, "/v1/usage/export?org_id=org-1&from=2026-02-01&to=2026-01-01", "")
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, req)
		require.Equal(t, http.StatusBadRequest, w.Code)
	})
}

func TestProjectBudget_LegacyNames(t *testing.T) {
	t.Parallel()
	put := func(t *testing.T, svc *mockBudgetService, body string) int {
		t.Helper()
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A"}), svc)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, internalSecretRequestWithProject(http.MethodPut, "/v1/project-budget", body, "proj-A"))
		return w.Code
	}

	t.Run("USE-060 reject and notify are saved as block and warn, and hold is accepted", func(t *testing.T) {
		t.Parallel()
		for sent, saved := range map[string]domain.CostBudgetAction{
			"reject": domain.CostBudgetBlock, "notify": domain.CostBudgetWarn, "hold": domain.CostBudgetHold,
			"block": domain.CostBudgetBlock, "warn": domain.CostBudgetWarn,
		} {
			svc := &mockBudgetService{}
			require.Equal(t, http.StatusOK, put(t, svc, `{"project_id":"proj-A","budget_microusd":10,"action":"`+sent+`"}`), sent)
			require.Len(t, svc.projectSet, 1)
			require.Equal(t, saved, svc.projectSet[0].OnBreach, sent)
		}
	})

	t.Run("USE-060 an unknown action is refused and nothing is saved", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{}
		require.Equal(t, http.StatusBadRequest, put(t, svc, `{"project_id":"proj-A","budget_microusd":10,"action":"ignore"}`))
		require.Empty(t, svc.projectSet)
		require.Empty(t, svc.deleted)
	})

	t.Run("USE-060 a limit of -1 removes the monthly budget", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{month: &domain.CostBudget{ID: "budget-9"}}
		require.Equal(t, http.StatusOK, put(t, svc, `{"project_id":"proj-A","budget_microusd":-1,"action":"notify"}`))
		require.Equal(t, []string{"budget-9"}, svc.deleted)
		require.Empty(t, svc.projectSet)
	})

	t.Run("USE-060 a rejected budget is a 400", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{err: usage.NewBudgetInvalid("limit_microusd must not be negative")}
		require.Equal(t, http.StatusBadRequest, put(t, svc, `{"project_id":"proj-A","budget_microusd":-5,"action":"reject"}`))
	})

	t.Run("USE-072 the monthly budget reads back under the same names", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{month: &domain.CostBudget{LimitMicroUSD: 200, OnBreach: domain.CostBudgetBlock}, spent: 50}
		srv := newBudgetTestServer(t, withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A"}), svc)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, internalSecretRequestWithProject(http.MethodGet, "/v1/project-budget?project_id=proj-A", "", "proj-A"))
		require.Equal(t, http.StatusOK, w.Code)
		require.JSONEq(t, `{"project_id":"proj-A","monthly_budget_microusd":200,"budget_action":"reject","current_spend_microusd":50,"percent_used":25}`, w.Body.String())
	})
}

// budgetCaller is the context an authenticated caller reaches a budget handler with.
func budgetCaller(projectID, orgID string) context.Context {
	ctx := context.WithValue(context.Background(), ctxScopesKey, []string{domain.ScopeAll})
	ctx = context.WithValue(ctx, ctxActorTypeKey, "api_key")
	ctx = context.WithValue(ctx, ctxProjectIDKey, projectID)
	if orgID != "" {
		ctx = context.WithValue(ctx, ctxOrgIDKey, orgID)
	}
	return ctx
}

func TestOrgCostBudgets_Access(t *testing.T) {
	t.Parallel()
	calls := map[string]func(*Server, context.Context) error{
		"list": func(s *Server, ctx context.Context) error {
			_, err := s.handleListOrgCostBudgets(ctx, &ListOrgCostBudgetsInput{OrgID: "org-A"})
			return err
		},
		"put": func(s *Server, ctx context.Context) error {
			_, err := s.handlePutOrgCostBudget(ctx, &PutOrgCostBudgetInput{OrgID: "org-A", Body: putOrgCostBudgetRequest{Period: "day", LimitMicroUSD: 5, OnBreach: "block"}})
			return err
		},
		"delete": func(s *Server, ctx context.Context) error {
			_, err := s.handleDeleteOrgCostBudget(ctx, &DeleteOrgCostBudgetInput{OrgID: "org-A", BudgetID: "budget-1"})
			return err
		},
		"timezone": func(s *Server, ctx context.Context) error {
			_, err := s.handlePutOrgCostTimezone(ctx, &PutOrgCostTimezoneInput{OrgID: "org-A", Body: orgCostTimezone{Timezone: "Asia/Tokyo"}})
			return err
		},
	}

	for name, call := range calls {
		t.Run("USE-130 "+name+" is allowed to a key of the organization", func(t *testing.T) {
			t.Parallel()
			require.NoError(t, call(newBudgetTestServer(t, &APIStoreMock{}, &mockBudgetService{}), budgetCaller("proj-A", "org-A")))
		})
		for caller, want := range map[string]struct {
			ctx    context.Context //nolint:containedctx // Each case carries the caller it runs as.
			status int
		}{
			"a project key or member": {ctx: budgetCaller("proj-A", ""), status: http.StatusForbidden},
			"an organization key bound to an environment": {
				ctx:    context.WithValue(budgetCaller("proj-A", "org-A"), ctxEnvironmentIDKey, "env-1"),
				status: http.StatusForbidden,
			},
			"another organization's key": {ctx: budgetCaller("proj-B", "org-B"), status: http.StatusNotFound},
		} {
			t.Run("USE-130 "+name+" is refused to "+caller, func(t *testing.T) {
				t.Parallel()
				svc := &mockBudgetService{}
				err := call(newBudgetTestServer(t, &APIStoreMock{}, svc), want.ctx)
				require.True(t, isHumaStatusError(err, want.status), "got %v", err)
				require.Empty(t, svc.orgSet)
				require.Empty(t, svc.deleted)
				require.Empty(t, svc.timezones)
			})
		}
	}

	t.Run("USE-130 another organization's budget id reads as not found", func(t *testing.T) {
		t.Parallel()
		srv := newBudgetTestServer(t, &APIStoreMock{}, &mockBudgetService{err: store.ErrCostBudgetNotFound})
		_, err := srv.handleDeleteOrgCostBudget(budgetCaller("proj-A", "org-A"), &DeleteOrgCostBudgetInput{OrgID: "org-A", BudgetID: "theirs"})
		require.True(t, isHumaStatusError(err, http.StatusNotFound), "got %v", err)
	})

	t.Run("USE-130 the internal caller reaches the organization routes", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{}
		srv := newBudgetTestServer(t, &APIStoreMock{}, svc)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPut, "/v1/organizations/org-A/cost-budgets", `{"period":"day","limit_microusd":5,"on_breach":"hold"}`))
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		require.Len(t, svc.orgSet, 1)
		require.Equal(t, "org-A", svc.orgSet[0].OrganizationID)
	})
}

func TestCostBudgetsAndHolds_ProjectAccess(t *testing.T) {
	t.Parallel()
	projects := func() *APIStoreMock {
		return withProjectOrgs(&APIStoreMock{}, map[string]string{"proj-A": "org-A", "proj-A2": "org-A", "proj-B": "org-B"})
	}

	t.Run("USE-072 a project key cannot change another project's budgets", func(t *testing.T) {
		t.Parallel()
		for _, target := range []string{"proj-A2", "proj-B"} {
			svc := &mockBudgetService{}
			_, err := newBudgetTestServer(t, projects(), svc).handlePutCostBudget(budgetCaller("proj-A", ""),
				&PutCostBudgetInput{Body: putCostBudgetRequest{ProjectID: target, Period: "day", LimitMicroUSD: 1, OnBreach: "block"}})
			require.True(t, isHumaStatusError(err, http.StatusForbidden), "%s: got %v", target, err)
			require.Empty(t, svc.projectSet)
		}
	})

	t.Run("USE-072 an organization key changes any project of its organization", func(t *testing.T) {
		t.Parallel()
		svc := &mockBudgetService{}
		_, err := newBudgetTestServer(t, projects(), svc).handlePutCostBudget(budgetCaller("proj-A", "org-A"),
			&PutCostBudgetInput{Body: putCostBudgetRequest{ProjectID: "proj-A2", Period: "run", LimitMicroUSD: 1, OnBreach: "warn"}})
		require.NoError(t, err)
		require.Len(t, svc.projectSet, 1)
	})

	t.Run("USE-130 only an organization key may approve past an organization budget", func(t *testing.T) {
		t.Parallel()
		for orgID, want := range map[string]bool{"": false, "org-A": true} {
			svc := &mockBudgetService{}
			_, err := newBudgetTestServer(t, projects(), svc).handleApproveCostHold(budgetCaller("proj-A", orgID),
				&ApproveCostHoldInput{RunID: "run-1", ProjectID: "proj-A"})
			require.NoError(t, err)
			require.Len(t, svc.approvals, 1)
			require.True(t, svc.approvals[0].Project, "org %q", orgID)
			require.Equal(t, want, svc.approvals[0].Organization, "org %q", orgID)
		}
	})

	t.Run("USE-059 approval errors map to statuses", func(t *testing.T) {
		t.Parallel()
		for status, failure := range map[int]error{
			http.StatusNotFound:  store.ErrCostHoldNotFound,
			http.StatusConflict:  usage.ErrBudgetHoldNotPaused,
			http.StatusForbidden: usage.ErrBudgetApprovalForbidden,
		} {
			svc := &mockBudgetService{err: failure}
			_, err := newBudgetTestServer(t, projects(), svc).handleApproveCostHold(budgetCaller("proj-A", ""),
				&ApproveCostHoldInput{RunID: "run-1", ProjectID: "proj-A"})
			require.True(t, isHumaStatusError(err, status), "%v: got %v", failure, err)
		}
	})
}

func TestAnomalyConfig_Floor(t *testing.T) {
	t.Parallel()

	put := func(t *testing.T, body string) (*mockAnomalyService, int) {
		t.Helper()
		anomalySvc := &mockAnomalyService{}
		srv := newUsageTestServerFull(t, usageTestServerOpts{anomalySvc: anomalySvc})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodPut, "/v1/anomaly-config?org_id=org-1", body))
		return anomalySvc, w.Code
	}

	t.Run("INS-074 a floor reaches the service, and an omitted one stays unset", func(t *testing.T) {
		t.Parallel()
		svc, status := put(t, `{"warning_threshold":3,"critical_threshold":10,"min_amount_microusd":0}`)
		require.Equal(t, http.StatusOK, status)
		require.NotNil(t, svc.setFloor)
		assert.Zero(t, *svc.setFloor)

		svc, status = put(t, `{"warning_threshold":3,"critical_threshold":10}`)
		require.Equal(t, http.StatusOK, status)
		assert.Nil(t, svc.setFloor)
	})

	t.Run("INS-074 the config read shows the floor", func(t *testing.T) {
		t.Parallel()
		srv := newUsageTestServerFull(t, usageTestServerOpts{anomalySvc: &mockAnomalyService{}})
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, authedRequest(http.MethodGet, "/v1/anomaly-config?org_id=org-1", ""))
		require.Equal(t, http.StatusOK, w.Code)
		assert.JSONEq(t, `{"warning_threshold":3,"critical_threshold":10,"min_amount_microusd":1000000}`, w.Body.String())
	})
}
