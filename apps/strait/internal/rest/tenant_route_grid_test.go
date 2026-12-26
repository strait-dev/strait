//nolint:nilnil // test doubles answer "nothing there" with nil, nil
package rest

import (
	"context"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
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

// The route grid replays every registered route with each kind of credential.
// The data belongs to secSweepOwner; the credential belongs to that project, to
// another project of its organization, or to a project of another one.

const (
	gridOrg      = "06a10000-0000-4000-8000-000000000001"
	gridOtherOrg = "06a20000-0000-4000-8000-000000000002"
	gridUser     = "user-grid"
	gridRawKey   = "strait_tenant_route_grid"
)

type gridRelation struct {
	name string
	// caller is the project the credential belongs to, and callerOrg its
	// organization. The data's project is in gridOrg.
	caller, callerOrg string
}

var gridRelations = []gridRelation{
	{name: "own project", caller: secSweepOwner, callerOrg: gridOrg},
	{name: "another project", caller: secSweepCaller, callerOrg: gridOrg},
	{name: "another organization", caller: secSweepCaller, callerOrg: gridOtherOrg},
}

// gridIssuers sign the tokens a grid server trusts.
type gridIssuers struct {
	session sessIssuer
	oidcPEM []byte
	oidc    func(t *testing.T) string
}

func newGridIssuers(t *testing.T) gridIssuers {
	t.Helper()
	key, pubPEM := mustOIDCKeyPair(t)
	return gridIssuers{
		session: newSessIssuer(t),
		oidcPEM: pubPEM,
		oidc: func(t *testing.T) string {
			t.Helper()
			token, err := jwt.NewWithClaims(jwt.SigningMethodRS256, jwt.MapClaims{
				"sub": gridUser, "azp": "grid-bot", "iss": "https://issuer.test", "aud": "aud-test",
				"exp": time.Now().Add(time.Hour).Unix(),
			}).SignedString(key)
			require.NoError(t, err)
			return token
		},
	}
}

// gridCredential is one kind of caller, holding everything it can hold in its
// own project and, for a person, the owner role of its organization.
type gridCredential struct {
	name string
	// orgKey makes the API key organization-wide.
	orgKey bool
	// member says the identity provider's user holds a role in the project;
	// otherwise the token is a machine the project maps.
	member    bool
	authorize func(t *testing.T, r *http.Request, issuers gridIssuers, project string)
}

func gridBearer(token func(t *testing.T, issuers gridIssuers) string) func(*testing.T, *http.Request, gridIssuers, string) {
	return func(t *testing.T, r *http.Request, issuers gridIssuers, project string) {
		t.Helper()
		r.Header.Set("Authorization", "Bearer "+token(t, issuers))
		r.Header.Set("X-Project-Id", project)
	}
}

func gridCredentials() []gridCredential {
	apiKey := gridBearer(func(*testing.T, gridIssuers) string { return gridRawKey })
	oidc := gridBearer(func(t *testing.T, i gridIssuers) string {
		t.Helper()
		return i.oidc(t)
	})
	session := gridBearer(func(t *testing.T, i gridIssuers) string {
		t.Helper()
		claims := jwt.MapClaims{
			"iss": "https://dashboard.test", "aud": "strait-session", "sub": gridUser, "sid": "session-grid",
			"token_use": "session", "iat": time.Now().Unix(), "exp": time.Now().Add(5 * time.Minute).Unix(),
		}
		token := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
		token.Header["kid"] = "dash-1"
		signed, err := token.SignedString(i.session.key)
		require.NoError(t, err)
		return signed
	})
	return []gridCredential{
		{name: "api key", authorize: apiKey},
		{name: "organization key", orgKey: true, authorize: apiKey},
		{name: "session", member: true, authorize: session},
		{name: "oidc user", member: true, authorize: oidc},
		{name: "oidc machine", authorize: oidc},
		{name: "management secret", authorize: func(_ *testing.T, r *http.Request, _ gridIssuers, project string) {
			r.Header.Set("X-Internal-Secret", "test-secret-value")
			r.Header.Set("X-Project-Id", project)
		}},
	}
}

// gridServices stands in for the usage services, which sit beside the store, and
// records their calls with it. A call about an organization names every project
// the organization holds.
type gridServices struct {
	st   *secSweepStore
	orgs map[string]string
}

func (g gridServices) SetProjectBudget(_ context.Context, scope store.ProjectScope, b domain.CostBudget) (domain.CostBudget, error) {
	g.record("SetProjectBudget", scope.ProjectID())
	return b, nil
}

func (g gridServices) ListProjectBudgets(_ context.Context, scope store.ProjectScope) ([]usage.BudgetStatus, error) {
	g.record("ListProjectBudgets", scope.ProjectID())
	return nil, nil
}

func (g gridServices) ProjectMonth(_ context.Context, scope store.ProjectScope) (*domain.CostBudget, int64, error) {
	g.record("GetProjectMonth", scope.ProjectID())
	return nil, 0, nil
}

func (g gridServices) DeleteProjectBudget(_ context.Context, scope store.ProjectScope, _ string) error {
	return g.ofRow("DeleteProjectBudget", scope, store.ErrCostBudgetNotFound)
}

func (g gridServices) SetOrgBudget(_ context.Context, org store.OrgScope, b domain.CostBudget) (domain.CostBudget, error) {
	g.record("SetOrgBudget", org.ProjectIDs()...)
	return b, nil
}

func (g gridServices) ListOrgBudgets(_ context.Context, org store.OrgScope) ([]domain.CostBudget, error) {
	g.record("ListOrgBudgets", org.ProjectIDs()...)
	return nil, nil
}

func (g gridServices) DeleteOrgBudget(_ context.Context, org store.OrgScope, _ string) error {
	g.record("DeleteOrgBudget", org.ProjectIDs()...)
	return nil
}

func (g gridServices) OrgTimezone(_ context.Context, org store.OrgScope) (string, error) {
	g.record("GetOrgTimezone", org.ProjectIDs()...)
	return "UTC", nil
}

func (g gridServices) SetOrgTimezone(_ context.Context, org store.OrgScope, _ string) error {
	g.record("SetOrgTimezone", org.ProjectIDs()...)
	return nil
}

func (g gridServices) ListHolds(_ context.Context, scope store.ProjectScope) ([]domain.CostHold, error) {
	g.record("ListHolds", scope.ProjectID())
	return nil, nil
}

func (g gridServices) Approve(_ context.Context, scope store.ProjectScope, _ string, _ usage.BudgetApprover) error {
	return g.ofRow("ApproveHold", scope, store.ErrCostHoldNotFound)
}

func (g gridServices) ReportRunCost(_ context.Context, scope store.ProjectScope, _ usage.CostReport) (usage.CostReportResult, error) {
	g.record("CreateRunCost", scope.ProjectID())
	return usage.CostReportResult{}, nil
}

func (g gridServices) GetCostHistory(_ context.Context, orgID string, _, _ time.Time) ([]usage.CostHistoryEntry, error) {
	g.ofOrg("GetCostHistory", orgID)
	return nil, nil
}

func (g gridServices) GetProjectCosts(_ context.Context, orgID string, _, _ time.Time) ([]usage.ProjectCostEntry, error) {
	g.ofOrg("GetProjectCosts", orgID)
	return nil, nil
}

func (g gridServices) ExportCostCSV(_ context.Context, orgID string, _, _ time.Time) ([]byte, error) {
	g.ofOrg("GetCostCSV", orgID)
	return nil, nil
}

func (g gridServices) DetectAnomalies(_ context.Context, orgID string) ([]insights.AnomalyAlert, error) {
	g.ofOrg("ListAnomalies", orgID)
	return nil, nil
}

func (g gridServices) GetAnomalyConfig(_ context.Context, orgID string) (*insights.AnomalyConfigResponse, error) {
	g.ofOrg("GetAnomalyConfig", orgID)
	return &insights.AnomalyConfigResponse{}, nil
}

func (g gridServices) SetAnomalyConfig(_ context.Context, orgID string, _, _ float64, _ *int64) error {
	g.ofOrg("SetAnomalyConfig", orgID)
	return nil
}

func (g gridServices) record(method string, names ...string) {
	g.st.mu.Lock()
	defer g.st.mu.Unlock()
	g.st.calls = append(g.st.calls, secSweepCall{Method: method, Args: names})
}

func (g gridServices) ofOrg(method, orgID string) {
	names := []string{orgID}
	for projectID, org := range g.orgs {
		if org == orgID {
			names = append(names, projectID)
		}
	}
	g.record(method, names...)
}

// ofRow answers as the store does for a row of the data's project: no other scope finds it, or changes anything.
func (g gridServices) ofRow(method string, scope store.ProjectScope, missing error) error {
	if scope.ProjectID() != secSweepOwner {
		return missing
	}
	g.record(method, scope.ProjectID())
	return nil
}

// newGridServer answers the reads that decide who the caller is from the
// relation, and every other call as the sweep store does.
func newGridServer(t *testing.T, issuers gridIssuers, credential gridCredential, relation gridRelation) (*Server, *secSweepStore) {
	t.Helper()
	st := newSecSweepStore()
	orgs := map[string]string{secSweepOwner: gridOrg, relation.caller: relation.callerOrg}
	projectsOf := func(orgID string) []string {
		var ids []string
		for _, id := range slices.Sorted(maps.Keys(orgs)) {
			if orgs[id] == orgID {
				ids = append(ids, id)
			}
		}
		return ids
	}
	project := func(id string) domain.Project {
		p := domain.Project{ID: id, OrgID: orgs[id]}
		if id == secSweepOwner {
			p.Name = secSweepCanary
		}
		return p
	}
	own := func(projectID string) bool { return projectID == relation.caller }
	ms := st.APIStoreMock
	ms.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) {
		key := &domain.APIKey{ID: "key-grid", ProjectID: relation.caller, Scopes: []string{domain.PermissionAll}}
		if credential.orgKey {
			key.OrgID = relation.callerOrg
		}
		return key, nil
	}
	ms.TouchAPIKeyLastUsedFunc = func(context.Context, string) error { return nil }
	ms.GetProjectFunc = func(_ context.Context, scope store.ProjectScope) (*domain.Project, error) {
		if _, ok := orgs[scope.ProjectID()]; !ok {
			return nil, store.ErrProjectNotFound
		}
		p := project(scope.ProjectID())
		return &p, nil
	}
	ms.ResolveOrgScopeFunc = func(_ context.Context, orgID string) (store.OrgScope, error) {
		return store.NewOrgScope(orgID, projectsOf(orgID)...)
	}
	ms.ListProjectsByOrgFunc = func(_ context.Context, org store.OrgScope) ([]domain.Project, error) {
		out := make([]domain.Project, 0, len(org.ProjectIDs()))
		for _, id := range org.ProjectIDs() {
			out = append(out, project(id))
		}
		return out, nil
	}
	ms.GetOrgMembershipFunc = func(_ context.Context, scope store.ProjectScope, _ string) (domain.OrgMembership, error) {
		membership := domain.OrgMembership{OrgID: orgs[scope.ProjectID()]}
		if membership.OrgID == relation.callerOrg {
			membership.Role = domain.OrgRoleOwner
		}
		return membership, nil
	}
	ms.GetOrgRoleFunc = func(_ context.Context, org store.OrgScope, _ string) (domain.OrgRole, error) {
		if org.OrgID() == relation.callerOrg {
			return domain.OrgRoleOwner, nil
		}
		return "", nil
	}
	ms.HasOrgMembershipRecordFunc = func(context.Context, store.ProjectScope, string) (bool, error) { return false, nil }
	ms.IsSessionRevokedFunc = func(context.Context, string) (bool, error) { return false, nil }
	ms.GetMemberRoleFunc = func(_ context.Context, projectID, userID string) (*domain.ProjectMemberRole, error) {
		// The user that a path names is a member of the data's project only.
		if !own(projectID) || (userID != gridUser && projectID != secSweepOwner) {
			return nil, nil
		}
		return &domain.ProjectMemberRole{ProjectID: projectID, UserID: userID, RoleID: "role-grid"}, nil
	}
	ms.GetUserPermissionsFunc = func(_ context.Context, projectID, _ string) ([]string, error) {
		if !own(projectID) {
			return nil, nil
		}
		return []string{domain.PermissionAll}, nil
	}
	ms.UserHasProjectAccessFunc = func(_ context.Context, _, projectID string) (bool, error) {
		return credential.member && own(projectID), nil
	}
	ms.ListOIDCClaimMappingsFunc = func(_ context.Context, scope store.ProjectScope) ([]domain.OIDCClaimMapping, error) {
		if !own(scope.ProjectID()) {
			return nil, nil
		}
		return []domain.OIDCClaimMapping{{
			ProjectID: scope.ProjectID(), ClaimName: "azp", ClaimValue: "grid-bot", RolePermissions: []string{domain.PermissionAll},
		}}, nil
	}

	srv := NewServer(ServerDeps{
		Config: &config.Config{
			InternalSecret: "test-secret-value", MaxBulkTriggerItems: 500, JWTSigningKey: testJWTSigningKey,
			SessionJWKSURL: issuers.session.server.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
			OIDCEnabled: true, OIDCIssuer: "https://issuer.test", OIDCAudience: "aud-test", OIDCPublicKeyPEM: string(issuers.oidcPEM),
		},
		Store:          st.APIStoreMock,
		Queue:          &mockQueue{},
		PubSub:         &mockPublisher{},
		PipelineEngine: secSweepEngine{t: t},
		BudgetService:  gridServices{st: st, orgs: orgs},
		CostService:    gridServices{st: st, orgs: orgs},
		AnomalyService: gridServices{st: st, orgs: orgs},
		Approvals:      gridApprovals{gridServices{st: st, orgs: orgs}},
	})
	closeOnCleanup(t, srv)
	return srv, st
}

// gridPath names the data's project and organization wherever a route takes
// one, and one of its resources everywhere else. The dates let the usage reads
// get as far as their service.
func gridPath(route string) string {
	var b strings.Builder
	for segment := range strings.SplitSeq(route, "/") {
		switch {
		case segment == "":
			continue
		case !strings.HasPrefix(segment, "{"):
			b.WriteString("/" + segment)
		case strings.Contains(strings.ToLower(segment), "project"),
			segment == "{id}" && strings.HasPrefix(route, "/v2/projects/"):
			b.WriteString("/" + secSweepOwner)
		case strings.Contains(strings.ToLower(segment), "org"):
			b.WriteString("/" + gridOrg)
		default:
			b.WriteString("/res-" + strings.ToLower(strings.Trim(segment, "{}")))
		}
	}
	return b.String() + "?project_id=" + secSweepOwner + "&organization_id=" + gridOrg + "&from=2026-01-01&to=2026-01-31"
}

type gridAnswer struct {
	code int
	// reached says the request got to the data's project: it was served a
	// resource or row of it, or ran a store call that names it.
	reached bool
}

func gridSend(t *testing.T, srv *Server, st *secSweepStore, bodies *secSweepBodies, rt secSweepRoute,
	credential gridCredential, issuers gridIssuers, relation gridRelation,
) gridAnswer {
	t.Helper()
	body := bodies.forRoute(rt.Method, rt.Route)
	if body == "" && rt.Method != http.MethodGet && rt.Method != http.MethodDelete {
		body = "{}"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	r := httptest.NewRequestWithContext(t.Context(), rt.Method, gridPath(rt.Route), strings.NewReader(body)).WithContext(ctx)
	r.Header.Set("Content-Type", "application/json")
	credential.authorize(t, r, issuers, relation.caller)

	start := st.callCount()
	w := httptest.NewRecorder()
	srv.ServeHTTP(w, r)

	answer := gridAnswer{code: w.Code}
	served := w.Code < http.StatusBadRequest
	leaked := strings.Contains(w.Body.String(), secSweepCanary) ||
		(served && strings.Contains(w.Body.String(), secSweepOwner))
	_, emptyOK := secSweepEmptyOK[secSweepName(rt)]
	byID := strings.Contains(rt.Route, "{") && !emptyOK

	st.mu.Lock()
	named := slices.ContainsFunc(st.calls[start:], func(c secSweepCall) bool {
		return c.Method != "GetProjectState" && slices.Contains(c.Args, secSweepOwner)
	})
	st.mu.Unlock()
	changed := slices.ContainsFunc(st.mutationsSince(start), func(c secSweepCall) bool {
		return c.Method != "AppendAuditEvents"
	})
	answer.reached = leaked || named || (byID && (served || changed))
	return answer
}

// TestTenantRouteGrid holds each credential to its own project over the whole
// route table. gridCrossing is every route on which one may reach another
// project, so a new way across fails here until it is listed.
func TestTenantRouteGrid(t *testing.T) {
	t.Parallel()

	issuers := newGridIssuers(t)

	for _, credential := range gridCredentials() {
		for _, relation := range gridRelations {
			t.Run("ACC-139 "+credential.name+" on "+relation.name, func(t *testing.T) {
				t.Parallel()

				srv, st := newGridServer(t, issuers, credential, relation)
				routes := secSweepRoutes(t, srv)
				require.Greater(t, len(routes), 150, "the grid must see the whole route table")
				bodies := newSecSweepBodies(t, srv)
				bodies.projectValue = secSweepOwner

				var reads, writes []string
				servedOwn := 0
				for _, rt := range routes {
					answer := gridSend(t, srv, st, bodies, rt, credential, issuers, relation)
					if answer.code < http.StatusBadRequest {
						servedOwn++
					}
					if !answer.reached {
						continue
					}
					if rt.Method == http.MethodGet {
						reads = append(reads, secSweepName(rt))
					} else {
						writes = append(writes, secSweepName(rt))
					}
				}

				if relation.caller == secSweepOwner {
					// Without this the other cells would pass on a credential that
					// reaches nothing at all.
					assert.Greater(t, servedOwn, 40, "the credential must work in its own project")
					return
				}
				crossing := gridCrossing[credential.name][relation.name]
				assert.Equal(t, crossing.reads, reads, "reads that reach the other project")
				assert.Equal(t, crossing.writes, writes, "writes that reach the other project")
			})
		}
	}
}

// TestTenantRouteGridRunToken holds a run token to its own run: no route of the
// management API takes one, and no run plane route takes one for another run.
//
//nolint:tparallel // counts the writes on the store the server shares.
func TestTenantRouteGridRunToken(t *testing.T) {
	t.Parallel()

	srv, st := newSecSweepServer(t)
	st.SetRunTokenStateFunc(func(context.Context, string) (domain.RunStateName, int, string, error) {
		return domain.RunStateRunning, 1, secSweepCaller, nil
	})
	token := secRunTokenMint(t, srv.config.JWTSigningKey, secRunTokenClaims(1))
	send := func(method, path string) (int, int) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		r := httptest.NewRequestWithContext(t.Context(), method, path, strings.NewReader(`{}`)).WithContext(ctx)
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		start := st.callCount()
		srv.ServeHTTP(w, r)
		return w.Code, len(st.mutationsSince(start))
	}

	//nolint:paralleltest // counts the writes on the store the server shares.
	t.Run("ACC-139 a run token is refused on every management route", func(t *testing.T) {
		routes := slices.DeleteFunc(secSweepRoutes(t, srv), func(rt secSweepRoute) bool {
			return !strings.HasPrefix(rt.Route, "/v2/") || secAuthPublicRoute(rt)
		})
		require.Greater(t, len(routes), 150, "the grid must see the whole route table")
		for _, rt := range routes {
			code, mutations := send(rt.Method, gridPath(rt.Route))
			assert.Equal(t, secRefusedStatus(rt), code, secSweepName(rt))
			assert.Zero(t, mutations, secSweepName(rt))
		}
	})

	//nolint:paralleltest // counts the writes on the store the server shares.
	t.Run("ACC-139 a run token is refused on another run's routes", func(t *testing.T) {
		routes := secRunTokenRoutes(t, srv)
		require.Greater(t, len(routes), 15, "the grid must see the run plane")
		for _, rt := range routes {
			path := strings.ReplaceAll(secRunTokenPath(rt.Route), secRunTokenRun, "run-of-another-project")
			code, mutations := send(rt.Method, path)
			assert.Equal(t, http.StatusForbidden, code, secSweepName(rt))
			assert.Zero(t, mutations, secSweepName(rt))
		}
	})
}

type gridReach struct {
	reads, writes []string
}

// An organization key reads and sets what its organization's projects hold in
// common. It deletes, suspends, and manages the members of none of them.
var gridOrgKey = gridReach{
	reads: []string{
		"GET /v2/api-keys/",
		"GET /v2/organizations/{organization_id}/anomaly-settings",
		"GET /v2/organizations/{organization_id}/cost-budget-timezone",
		"GET /v2/organizations/{organization_id}/cost-budgets",
		"GET /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
		"GET /v2/organizations/{organization_id}/jobs",
		"GET /v2/organizations/{organization_id}/runs",
		"GET /v2/organizations/{organization_id}/usage-anomalies",
		"GET /v2/organizations/{organization_id}/usage-by-project",
		"GET /v2/organizations/{organization_id}/usage-export",
		"GET /v2/organizations/{organization_id}/usage-history",
		"GET /v2/projects/",
		"GET /v2/projects/{project_id}/",
	},
	writes: []string{
		"PATCH /v2/organizations/{organization_id}/anomaly-settings",
		"PATCH /v2/organizations/{organization_id}/cost-budget-timezone",
		"POST /v2/organizations/{organization_id}/cost-budgets",
		"DELETE /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
		"PATCH /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
	},
}

// An owner of the organization with no role in a project reaches the
// organization's own settings and usage, not the project's.
var gridOrgOwner = gridReach{
	reads: []string{
		"GET /v2/api-keys/",
		"GET /v2/organizations/{organization_id}/anomaly-settings",
		"GET /v2/organizations/{organization_id}/cost-budget-timezone",
		"GET /v2/organizations/{organization_id}/cost-budgets",
		"GET /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
		"GET /v2/organizations/{organization_id}/usage-anomalies",
		"GET /v2/organizations/{organization_id}/usage-by-project",
		"GET /v2/organizations/{organization_id}/usage-export",
		"GET /v2/organizations/{organization_id}/usage-history",
	},
	writes: []string{
		"PATCH /v2/organizations/{organization_id}/anomaly-settings",
		"PATCH /v2/organizations/{organization_id}/cost-budget-timezone",
		"POST /v2/organizations/{organization_id}/cost-budgets",
		"DELETE /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
		"PATCH /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
	},
}

// An absent entry means the credential reaches nothing there.
var gridCrossing = map[string]map[string]gridReach{
	"organization key": {"another project": gridOrgKey},
	"session":          {"another project": gridOrgOwner},
	"oidc user":        {"another project": gridOrgOwner},
	"management secret": {
		"another project": {
			reads: gridOrgKey.reads,
			writes: []string{
				"DELETE /v2/instance/organizations/{organization_id}/members/{user_id}",
				"PUT /v2/instance/organizations/{organization_id}/members/{user_id}",
				"POST /v2/instance/projects/{project_id}/resume",
				"POST /v2/instance/projects/{project_id}/suspend",
				"PATCH /v2/organizations/{organization_id}/anomaly-settings",
				"PATCH /v2/organizations/{organization_id}/cost-budget-timezone",
				"POST /v2/organizations/{organization_id}/cost-budgets",
				"DELETE /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
				"PATCH /v2/organizations/{organization_id}/cost-budgets/{cost_budget_id}",
				"DELETE /v2/projects/{project_id}/",
			},
		},
		// No entry for another organization: a secret that names a project acts
		// for it and reaches nothing outside that project's organization.
	},
}
