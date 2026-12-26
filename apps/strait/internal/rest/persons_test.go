package rest

import (
	"context"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"strait/internal/config"
	"strait/internal/domain"
	"strait/internal/store"
)

// personStore holds one person: their role in the organization org-1 of sessTestProject, and their role in that
// project, which may be none.
func personStore(orgRole domain.OrgRole, projectRole string) *APIStoreMock {
	ms := sessStore()
	ms.GetOrgMembershipFunc = func(_ context.Context, scope store.ProjectScope, _ string) (domain.OrgMembership, error) {
		if scope.ProjectID() != sessTestProject {
			return domain.OrgMembership{}, store.ErrProjectNotFound
		}
		return domain.OrgMembership{OrgID: "org-1", Role: orgRole}, nil
	}
	ms.GetMemberRoleFunc = func(_ context.Context, projectID, userID string) (*domain.ProjectMemberRole, error) {
		if projectRole == "" {
			return nil, nil //nolint:nilnil // The person has no role in the project.
		}
		return &domain.ProjectMemberRole{ProjectID: projectID, UserID: userID, RoleID: "role-" + projectRole}, nil
	}
	ms.GetUserPermissionsFunc = func(context.Context, string, string) ([]string, error) {
		return domain.BuiltInRolePermissions[projectRole], nil
	}
	ms.GetProjectRoleFunc = func(_ context.Context, _ store.ProjectScope, id string) (*domain.ProjectRole, error) {
		return &domain.ProjectRole{ID: id, ProjectID: sessTestProject, Name: strings.TrimPrefix(id, "role-")}, nil
	}
	ms.ResolveOrgScopeFunc = func(_ context.Context, orgID string) (store.OrgScope, error) {
		if orgID != "org-1" {
			return store.NewOrgScope(orgID)
		}
		return store.NewOrgScope(orgID, sessTestProject)
	}
	ms.GetOrgRoleFunc = func(_ context.Context, org store.OrgScope, _ string) (domain.OrgRole, error) {
		if org.OrgID() != "org-1" {
			return "", nil
		}
		return orgRole, nil
	}
	return ms
}

func personConfig(issuer sessIssuer) *config.Config {
	return &config.Config{
		InternalSecret: "test-secret-value", JWTSigningKey: testJWTSigningKey,
		SessionJWKSURL: issuer.server.URL, SessionIssuer: "https://dashboard.test", SessionAudience: "strait-session",
	}
}

// withoutProject is a session request that names no project in its header.
func withoutProject(token, method, path, body string) *http.Request {
	r := sessRequest(token, method, path, body)
	r.Header.Del("X-Project-Id")
	return r
}

func TestGetMe(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	me := func(t *testing.T, w *httptest.ResponseRecorder) Me {
		t.Helper()
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var got Me
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &got))
		return got
	}

	for _, role := range []string{"admin", "operator", "viewer", "triggerer"} {
		t.Run("a person with the role "+role, func(t *testing.T) {
			t.Parallel()
			got := me(t, issuer.serve(t, personStore(domain.OrgRoleMember, role), sessRequest(issuer.token(t, time.Now()), http.MethodGet, "/v2/me", "")))

			assert.Equal(t, Me{
				Kind: "user", ID: sessTestUser, ProjectID: sessTestProject,
				Role: &MeRole{ID: "role-" + role, Name: role}, Permissions: domain.BuiltInRolePermissions[role],
			}, got)
		})
	}
	t.Run("a member with no role in the project", func(t *testing.T) {
		t.Parallel()
		got := me(t, issuer.serve(t, personStore(domain.OrgRoleMember, ""), sessRequest(issuer.token(t, time.Now()), http.MethodGet, "/v2/me", "")))

		assert.Equal(t, Me{Kind: "user", ID: sessTestUser, ProjectID: sessTestProject, Permissions: []string{}}, got)
	})
	for name, project := range map[string]string{"names no project": "", "names a project that is gone": "33333333-3333-3333-3333-333333333333"} {
		t.Run("a person whose session "+name, func(t *testing.T) {
			t.Parallel()
			got := me(t, issuer.serve(t, personStore(domain.OrgRoleMember, "admin"), withoutProject(issuer.sign(t, time.Now(), project), http.MethodGet, "/v2/me", "")))

			assert.Equal(t, Me{Kind: "user", ID: sessTestUser, Permissions: []string{}}, got)
		})
	}
	t.Run("a person who names a project that they cannot enter is refused", func(t *testing.T) {
		t.Parallel()
		request := sessRequest(issuer.token(t, time.Now()), http.MethodGet, "/v2/me", "")
		request.Header.Set("X-Project-Id", "33333333-3333-3333-3333-333333333333")

		w := issuer.serve(t, personStore(domain.OrgRoleMember, "admin"), request)

		assert.Equal(t, http.StatusForbidden, w.Code, w.Body.String())
	})
	t.Run("an API key that is bound to an environment", func(t *testing.T) {
		t.Parallel()
		ms := sessStore()
		ms.GetAPIKeyByHashFunc = func(context.Context, string) (*domain.APIKey, error) {
			return &domain.APIKey{ID: "key-1", ProjectID: sessTestProject, EnvironmentID: "env-1", Scopes: []string{domain.PermissionJobsTrigger}, CreatedAt: time.Now()}, nil
		}
		ms.TouchAPIKeyLastUsedFunc = func(context.Context, string) error { return nil }

		got := me(t, issuer.serve(t, ms, sessRequest(streamRawKey, http.MethodGet, "/v2/me", "")))

		assert.Equal(t, Me{Kind: "api_key", ID: "key-1", ProjectID: sessTestProject, EnvironmentID: "env-1", Permissions: []string{domain.PermissionJobsTrigger}}, got)
	})
	t.Run("the internal secret", func(t *testing.T) {
		t.Parallel()
		got := me(t, issuer.serve(t, sessStore(), authedRequest(http.MethodGet, "/v2/me", "")))

		assert.Equal(t, "internal", got.Kind)
		assert.Equal(t, []string{domain.PermissionAll}, got.Permissions)
	})
}

// Many checks take a caller without a project for the operator. So a person without one gets to a few routes, each of
// which checks the person itself, and to no other.
func TestAPersonWithoutAProjectReachesOnlyTheRoutesThatNeedNone(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	srv := newUsageTestServerFull(t, usageTestServerOpts{config: personConfig(issuer), store: personStore(domain.OrgRoleOwner, "admin"), costSvc: &mockCostService{}})
	token := issuer.token(t, time.Now())

	var reached []string
	for _, op := range mountedTable(t).ops {
		if op.plane == PlanePublic || op.plane == PlaneDeviceLogin || op.plane == PlaneRun || op.plane == PlaneWorkflowCall {
			continue
		}
		method, path, body := walkRequest(op)
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, withoutProject(token, method, path, body))
		switch w.Code {
		case http.StatusForbidden:
		case http.StatusNotFound:
			if op.plane != PlaneInstance {
				reached = append(reached, op.id)
			}
		default:
			reached = append(reached, op.id)
		}
	}

	assert.ElementsMatch(t, []string{
		"get-me", "create-project",
		"get-usage-history", "get-usage-by-project", "list-usage-anomalies", "export-usage", "get-anomaly-settings", "update-anomaly-settings",
	}, reached)
}

func TestOrganizationUsageOfAPerson(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	serve := func(t *testing.T, role domain.OrgRole, projectRole, orgID string, named bool) int {
		t.Helper()
		srv := newUsageTestServerFull(t, usageTestServerOpts{config: personConfig(issuer), store: personStore(role, projectRole), costSvc: &mockCostService{}})
		request := withoutProject(issuer.token(t, time.Now()), http.MethodGet, "/v2/organizations/"+orgID+"/usage-history"+usageHistoryQuery, "")
		if named {
			request.Header.Set("X-Project-Id", sessTestProject)
		}
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, request)
		return w.Code
	}
	for _, named := range []bool{true, false} {
		assert.Equal(t, http.StatusOK, serve(t, domain.OrgRoleOwner, "", "org-1", named), "an owner")
		assert.Equal(t, http.StatusOK, serve(t, domain.OrgRoleAdmin, "", "org-1", named), "an admin of the organization")
		assert.Equal(t, http.StatusForbidden, serve(t, domain.OrgRoleMember, "admin", "org-1", named), "a project admin who is a member")
		assert.Equal(t, http.StatusNotFound, serve(t, domain.OrgRoleOwner, "admin", "org-2", named), "the owner of another organization")
	}
}

func TestDeleteProjectOfAPerson(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	for name, c := range map[string]struct {
		org     domain.OrgRole
		project string
		path    string
		want    int
	}{
		"an owner without a role in it":             {domain.OrgRoleOwner, "", sessTestProject, http.StatusNoContent},
		"an admin of it":                            {domain.OrgRoleMember, "admin", sessTestProject, http.StatusNoContent},
		"an organization admin without a role":      {domain.OrgRoleAdmin, "", sessTestProject, http.StatusForbidden},
		"a member without a role":                   {domain.OrgRoleMember, "", sessTestProject, http.StatusForbidden},
		"an owner whose role there does not let it": {domain.OrgRoleOwner, "viewer", sessTestProject, http.StatusForbidden},
		"an owner who acts in another project":      {domain.OrgRoleOwner, "", "33333333-3333-3333-3333-333333333333", http.StatusForbidden},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ms := personStore(c.org, c.project)
			deleted := 0
			ms.DeleteProjectFunc = func(context.Context, store.ProjectScope) error { deleted++; return nil }

			w := issuer.serve(t, ms, sessRequest(issuer.token(t, time.Now()), http.MethodDelete, "/v2/projects/"+c.path, ""))

			assert.Equal(t, c.want, w.Code, w.Body.String())
			assert.Equal(t, c.want == http.StatusNoContent, deleted == 1)
		})
	}
}

// The dashboard calls the API for everyone from one address. What one person does, or a forged token, must not shut
// out the others.
func TestPeopleOfOneAddressAreCountedApart(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	server := func(t *testing.T, change func(*config.Config)) *Server {
		t.Helper()
		redisClient := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
		t.Cleanup(func() { _ = redisClient.Close() })
		cfg := personConfig(issuer)
		if change != nil {
			change(cfg)
		}
		srv := NewServer(ServerDeps{Config: cfg, Store: personStore(domain.OrgRoleMember, "admin"), Queue: &mockQueue{}, RedisClient: redisClient})
		closeOnCleanup(t, srv)
		return srv
	}
	get := func(srv *Server, token string) int {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, sessRequest(token, http.MethodGet, "/v2/roles", ""))
		return w.Code
	}

	t.Run("ACC-019 refused tokens lock their address out, and no valid token with it", func(t *testing.T) {
		t.Parallel()
		srv := server(t, nil)
		expired, codes := issuer.token(t, time.Now().Add(-time.Hour)), map[int]int{}
		for range 12 {
			codes[get(srv, expired)]++
		}

		assert.Equal(t, map[int]int{http.StatusUnauthorized: 10, http.StatusTooManyRequests: 2}, codes)
		assert.Equal(t, http.StatusOK, get(srv, issuer.token(t, time.Now())))
	})
	for name, change := range map[string]func(*config.Config){
		"the limit of every request": func(c *config.Config) { c.RateLimitRequests, c.RateLimitWindow = 3, time.Minute },
		"the default limit of a key": func(c *config.Config) { c.DefaultAPIKeyRateLimit, c.DefaultAPIKeyRateWindowSecs = 3, 60 },
	} {
		t.Run("a person has a bucket of their own in "+name, func(t *testing.T) {
			t.Parallel()
			srv := server(t, change)
			first, second := issuer.person(t, "user-1"), issuer.person(t, "user-2")
			for range 3 {
				require.Equal(t, http.StatusOK, get(srv, first))
			}

			assert.Equal(t, http.StatusTooManyRequests, get(srv, first))
			assert.Equal(t, http.StatusOK, get(srv, second))
		})
	}
	t.Run("a token that does not verify is counted by its address, whoever it names", func(t *testing.T) {
		t.Parallel()
		srv := server(t, func(c *config.Config) { c.RateLimitRequests, c.RateLimitWindow = 3, time.Minute })
		forger := newSessIssuer(t)
		for _, user := range []string{"user-1", "user-2", "user-3"} {
			require.Equal(t, http.StatusUnauthorized, get(srv, forger.person(t, user)))
		}

		assert.Equal(t, http.StatusTooManyRequests, get(srv, forger.person(t, "user-4")))
		assert.Equal(t, http.StatusOK, get(srv, issuer.person(t, "user-1")))
	})
	t.Run("ACC-022 a forwarded address counts only from a trusted proxy", func(t *testing.T) {
		t.Parallel()
		request := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/v2/roles", nil)
		request.Header.Set("X-Forwarded-For", "203.0.113.9")

		direct, err := server(t, nil).rateLimitKeyByCaller(request)
		require.NoError(t, err)
		proxied, err := server(t, func(c *config.Config) { c.TrustedProxies = []string{"192.0.2.0/24"} }).rateLimitKeyByCaller(request)
		require.NoError(t, err)

		assert.Equal(t, "192.0.2.1", direct)
		assert.Equal(t, "203.0.113.9", proxied)
	})
}

// person is the token of a session of userID.
func (i sessIssuer) person(t *testing.T, userID string) string {
	t.Helper()
	return i.signFor(t, userID, time.Now(), "")
}

// A network without https gets the public key itself in place of the address of the key set.
func TestSessionsWithAPublicKeyInPlaceOfAKeySet(t *testing.T) {
	t.Parallel()
	issuer := newSessIssuer(t)
	der, err := x509.MarshalPKIXPublicKey(&issuer.key.PublicKey)
	require.NoError(t, err)
	cfg := personConfig(issuer)
	cfg.SessionJWKSURL = ""
	cfg.SessionPublicKeyPEM = string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}))
	srv := NewServer(ServerDeps{Config: cfg, Store: personStore(domain.OrgRoleMember, "admin"), Queue: &mockQueue{}})
	closeOnCleanup(t, srv)
	for name, c := range map[string]struct {
		issuer sessIssuer
		want   int
	}{
		"the key of the dashboard": {issuer, http.StatusOK},
		"another key":              {newSessIssuer(t), http.StatusUnauthorized},
	} {
		w := httptest.NewRecorder()
		srv.ServeHTTP(w, sessRequest(c.issuer.token(t, time.Now()), http.MethodGet, "/v2/roles", ""))
		assert.Equal(t, c.want, w.Code, "%s: %s", name, w.Body)
	}
}
